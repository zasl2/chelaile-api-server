import {
  fetchLineDetail,
  fetchRefresh,
  fetchTimetable,
  type LeanLineDetail,
  type LeanRefresh,
  type LeanTimetable,
} from "./lines.js";
import {
  fetchStopDetail,
  type LeanStation,
  type LeanStopDetail,
} from "./stops.js";

export interface StopBoardArgs {
  cityId: string;
  physicalStId: string;
  namesakeStId?: string;
  firstLineId?: string;
  lat?: string;
  lng?: string;
}

type StopLine = LeanStopDetail["stations"][number]["lines"][number];
type RefreshLine = LeanRefresh["lines"][number];
type RefreshBus = RefreshLine["buses"][number];

export interface StopBoardWarning {
  stage: "refresh" | "line_detail" | "timetable";
  lineId?: string;
  message: string;
}

export interface StopBoardDirection {
  lineId: string;
  name: string;
  lineNo: string | null;
  direction: number;
  targetOrder?: number;
  targetStationId?: string;
  startSn: string;
  endSn: string;
  firstTime?: string;
  lastTime?: string;
  price?: string;
  stationsNum?: number;
  routeStations: LeanLineDetail["stations"];
  reverseDirection: LeanLineDetail["reverseDirection"];
  vehicles: RefreshBus[];
  timetable: LeanTimetable | null;
  hasTimetable: boolean;
}

export interface StopBoard {
  station: (Omit<LeanStation, "lines"> & {
    physicalStId: string;
    directionCount: number;
    platforms: number;
  }) | null;
  directions: StopBoardDirection[];
  warnings: StopBoardWarning[];
  counts: {
    directions: number;
    timetablesWithSchedule: number;
    timetablesWithoutSchedule: number;
    failedLineDetails: number;
    failedRefreshBatches: number;
    failedTimetables: number;
  };
  generatedAt: string;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function sortVehicles(buses: RefreshBus[]): RefreshBus[] {
  return [...buses].sort((a, b) => {
    const at = a.eta?.travelTime;
    const bt = b.eta?.travelTime;
    const av = at != null && at > 0 ? at : Number.MAX_SAFE_INTEGER;
    const bv = bt != null && bt > 0 ? bt : Number.MAX_SAFE_INTEGER;
    return av - bv;
  });
}

function fallbackVehicles(line: StopLine): RefreshBus[] {
  return line.buses.map((bus) => ({
    busId: bus.busId,
    order: bus.order,
    capacity: bus.capacity,
    ...(bus.distanceToDest != null
      ? { distanceToDest: bus.distanceToDest }
      : {}),
    eta:
      bus.travelTime > 0
        ? {
            travelTime: bus.travelTime,
            arrivalTime: bus.arrivalTime,
          }
        : null,
  }));
}

export async function fetchStopBoard(args: StopBoardArgs): Promise<StopBoard> {
  const detail = await fetchStopDetail(args);
  const station = detail.stations[0];
  if (!station) {
    return {
      station: null,
      directions: [],
      warnings: [],
      counts: {
        directions: 0,
        timetablesWithSchedule: 0,
        timetablesWithoutSchedule: 0,
        failedLineDetails: 0,
        failedRefreshBatches: 0,
        failedTimetables: 0,
      },
      generatedAt: new Date().toISOString(),
    };
  }

  const warnings: StopBoardWarning[] = [];
  const lines = station.lines;

  const refreshEntries: Array<{ lineId: string; pair: string }> = [];
  for (const line of lines) {
    if (line.targetOrder == null || !line.targetStationId) {
      warnings.push({
        stage: "refresh",
        lineId: line.lineId,
        message: "Stop detail did not provide targetOrder/targetStationId.",
      });
      continue;
    }
    refreshEntries.push({
      lineId: line.lineId,
      pair: `${line.lineId},${line.targetStationId},,${line.targetOrder}`,
    });
  }

  const refreshBatches: string[] = [];
  for (let i = 0; i < refreshEntries.length; i += 10) {
    refreshBatches.push(
      refreshEntries
        .slice(i, i + 10)
        .map((entry) => entry.pair)
        .join(";"),
    );
  }

  const [lineDetailResults, refreshResults] = await Promise.all([
    Promise.allSettled(
      lines.map((line) =>
        fetchLineDetail(args.cityId, line.lineId, args.lat, args.lng),
      ),
    ),
    Promise.allSettled(
      refreshBatches.map((lineStn) => fetchRefresh(args.cityId, lineStn)),
    ),
  ]);

  const lineDetails = new Map<string, LeanLineDetail>();
  lineDetailResults.forEach((result, index) => {
    const line = lines[index];
    if (result.status === "fulfilled") {
      lineDetails.set(line.lineId, result.value);
    } else {
      warnings.push({
        stage: "line_detail",
        lineId: line.lineId,
        message: errorMessage(result.reason),
      });
    }
  });

  const refreshed = new Map<string, RefreshLine>();
  let failedRefreshBatches = 0;
  refreshResults.forEach((result, index) => {
    if (result.status === "fulfilled") {
      for (const item of result.value.lines) {
        refreshed.set(item.line.lineId, item);
      }
    } else {
      failedRefreshBatches++;
      warnings.push({
        stage: "refresh",
        message: `Refresh batch ${index + 1}: ${errorMessage(result.reason)}`,
      });
    }
  });

  const timetableJobs: Array<{
    lineId: string;
    promise: Promise<LeanTimetable>;
  }> = [];
  for (const line of lines) {
    const lineDetail = lineDetails.get(line.lineId);
    const lineNo = lineDetail?.line.lineNo;
    if (!lineNo) {
      warnings.push({
        stage: "timetable",
        lineId: line.lineId,
        message: "Line detail did not provide an internal lineNo.",
      });
      continue;
    }
    if (line.direction !== 0 && line.direction !== 1) {
      warnings.push({
        stage: "timetable",
        lineId: line.lineId,
        message: `Unsupported direction ${line.direction}.`,
      });
      continue;
    }
    timetableJobs.push({
      lineId: line.lineId,
      promise: fetchTimetable({
        cityId: args.cityId,
        lineId: line.lineId,
        lineNo,
        direction: String(line.direction) as "0" | "1",
      }),
    });
  }

  const timetableResults = await Promise.allSettled(
    timetableJobs.map((job) => job.promise),
  );
  const timetables = new Map<string, LeanTimetable>();
  let failedTimetables = 0;
  timetableResults.forEach((result, index) => {
    const lineId = timetableJobs[index].lineId;
    if (result.status === "fulfilled") {
      timetables.set(lineId, result.value);
    } else {
      failedTimetables++;
      warnings.push({
        stage: "timetable",
        lineId,
        message: errorMessage(result.reason),
      });
    }
  });

  const directions = lines.map<StopBoardDirection>((line) => {
    const lineDetail = lineDetails.get(line.lineId);
    const timetable = timetables.get(line.lineId) ?? null;
    const refresh = refreshed.get(line.lineId);
    const vehicles = sortVehicles(
      refresh?.buses ?? fallbackVehicles(line),
    );
    const lineNo = lineDetail?.line.lineNo || null;
    const hasTimetable =
      timetable?.timeTableType === 1 &&
      Array.isArray(timetable.timetable) &&
      timetable.timetable.length > 0;

    return {
      lineId: line.lineId,
      name: line.name,
      lineNo,
      direction: line.direction,
      ...(line.targetOrder != null ? { targetOrder: line.targetOrder } : {}),
      ...(line.targetStationId
        ? { targetStationId: line.targetStationId }
        : {}),
      startSn: lineDetail?.line.startSn ?? line.startSn,
      endSn: lineDetail?.line.endSn ?? line.endSn,
      ...(lineDetail?.line.firstTime ?? line.firstTime
        ? { firstTime: lineDetail?.line.firstTime ?? line.firstTime }
        : {}),
      ...(lineDetail?.line.lastTime ?? line.lastTime
        ? { lastTime: lineDetail?.line.lastTime ?? line.lastTime }
        : {}),
      ...(lineDetail?.line.price ?? line.price
        ? { price: lineDetail?.line.price ?? line.price }
        : {}),
      ...(lineDetail?.line.stationsNum != null
        ? { stationsNum: lineDetail.line.stationsNum }
        : {}),
      routeStations: lineDetail?.stations ?? [],
      reverseDirection: lineDetail?.reverseDirection ?? null,
      vehicles,
      timetable,
      hasTimetable,
    };
  });

  const timetablesWithSchedule = directions.filter(
    (direction) => direction.hasTimetable,
  ).length;

  return {
    station: {
      sId: station.sId,
      sn: station.sn,
      lat: station.lat,
      lng: station.lng,
      ...(station.distance != null ? { distance: station.distance } : {}),
      physicalStId: args.physicalStId,
      directionCount: lines.length,
      platforms: detail.stations.length,
      metros: station.metros,
    },
    directions,
    warnings,
    counts: {
      directions: directions.length,
      timetablesWithSchedule,
      timetablesWithoutSchedule: directions.length - timetablesWithSchedule,
      failedLineDetails: lineDetailResults.filter(
        (result) => result.status === "rejected",
      ).length,
      failedRefreshBatches,
      failedTimetables,
    },
    generatedAt: new Date().toISOString(),
  };
}
