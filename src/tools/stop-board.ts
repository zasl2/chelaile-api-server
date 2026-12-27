import {
  fetchLineDetailRaw,
  fetchLineRouteRaw,
  fetchRefreshRaw,
  fetchTimetableRaw,
  reshapeLineDetail,
  reshapeRefresh,
  reshapeTimetable,
  type LeanLineDetail,
  type LeanRefresh,
  type LeanTimetable,
  type RawLineDetailResponse,
  type RawLineRouteResponse,
  type RawRefreshResponse,
  type RawTimetableResponse,
} from "./lines.js";
import {
  fetchNearbyStops,
  fetchStopDetailRaw,
  reshapeStopDetail,
  type LeanStation,
  type LeanStopDetail,
  type RawStopDetailResponse,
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
  stage: "stop_detail" | "refresh" | "line_detail" | "route" | "timetable";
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
  preArrivalTime?: string;
  depDesc?: string;
  routeStations: LeanLineDetail["stations"];
  reverseDirection: LeanLineDetail["reverseDirection"];
  vehicles: RefreshBus[];
  timetable: LeanTimetable | null;
  hasTimetable: boolean;
  rawLineDetail?: RawLineDetailResponse;
  rawRoute?: RawLineRouteResponse;
  rawTimetable?: RawTimetableResponse;
}

export interface StopBoard {
  station: StopBoardStation | null;
  directions: StopBoardDirection[];
  warnings: StopBoardWarning[];
  counts: StopBoardCounts;
  generatedAt: string;
  rawStopDetail?: RawStopDetailResponse;
  rawRefresh?: RawRefreshResponse[];
}

export interface StopBoardStation extends Omit<LeanStation, "lines"> {
    physicalStId: string;
    directionCount: number;
    platforms: number;
}

export interface StopBoardCounts {
  directions: number;
  timetablesWithSchedule: number;
  timetablesWithoutSchedule: number;
  failedLineDetails: number;
  failedRefreshBatches: number;
  failedRoutes: number;
  failedTimetables: number;
}

export interface StopBoardSeedDirection {
  lineId: string;
  name: string;
  direction: number;
  targetOrder?: number;
  targetStationId?: string;
  startSn: string;
  endSn: string;
  firstTime?: string;
  lastTime?: string;
  price?: string;
  vehicles: RefreshBus[];
}

export type StopBoardStreamEvent =
  | {
      type: "station";
      at: string;
      station: StopBoardStation;
      directions: StopBoardSeedDirection[];
      rawStopDetail: RawStopDetailResponse;
    }
  | {
      type: "realtime";
      at: string;
      directions: Array<{ lineId: string; vehicles: RefreshBus[] }>;
      rawRefresh: RawRefreshResponse[];
    }
  | {
      type: "routes";
      at: string;
      directions: Array<{
        lineId: string;
        lineNo: string | null;
        startSn: string;
        endSn: string;
        firstTime?: string;
        lastTime?: string;
        price?: string;
        stationsNum?: number;
        preArrivalTime?: string;
        depDesc?: string;
        routeStations: LeanLineDetail["stations"];
        reverseDirection: LeanLineDetail["reverseDirection"];
        rawLineDetail: RawLineDetailResponse | null;
      }>;
    }
  | {
      type: "route";
      at: string;
      directions: Array<{
        lineId: string;
        rawRoute: RawLineRouteResponse | null;
      }>;
    }
  | {
      type: "timetables";
      at: string;
      directions: Array<{
        lineId: string;
        timetable: LeanTimetable | null;
        hasTimetable: boolean;
        rawTimetable: RawTimetableResponse | null;
      }>;
    }
  | {
      type: "done";
      at: string;
      counts: StopBoardCounts;
      warnings: StopBoardWarning[];
      generatedAt: string;
    }
  | { type: "error"; at: string; message: string };

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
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

export async function fetchStopBoard(
  args: StopBoardArgs,
  onEvent?: (event: StopBoardStreamEvent) => void | Promise<void>,
): Promise<StopBoard> {
  const emit = async (event: StopBoardStreamEvent): Promise<void> => {
    if (onEvent) await onEvent(event);
  };
  const rawStopDetail = await fetchStopDetailRaw(args);
  const detail = reshapeStopDetail(rawStopDetail);
  const station = detail.stations[0];
  if (!station) {
    const counts = {
      directions: 0,
      timetablesWithSchedule: 0,
      timetablesWithoutSchedule: 0,
      failedLineDetails: 0,
      failedRefreshBatches: 0,
      failedRoutes: 0,
      failedTimetables: 0,
    };
    const generatedAt = new Date().toISOString();
    await emit({
      type: "done",
      at: generatedAt,
      counts,
      warnings: [],
      generatedAt,
    });
    return {
      station: null,
      directions: [],
      warnings: [],
      counts,
      generatedAt,
    };
  }

  const warnings: StopBoardWarning[] = [];
  const lines = [...station.lines];

  // Upstream stop detail sometimes returns a duplicate station row with stub
  // line names but no lineId (for example a line that is present in nearby
  // results). Recover those lines from nearby so the board is not silently
  // missing a route.
  const knownLineNames = new Set(lines.map((line) => line.name.trim()));
  const missingNames = new Set<string>();
  for (const rawStation of rawStopDetail.stationList ?? []) {
    for (const rawLine of rawStation.lines ?? []) {
      const name = rawLine.line?.name?.trim();
      if (name && !rawLine.line?.lineId && !knownLineNames.has(name)) {
        missingNames.add(name);
      }
    }
  }
  if (missingNames.size && station.lat != null && station.lng != null) {
    try {
      const nearby = await fetchNearbyStops(
        args.cityId,
        String(station.lat),
        String(station.lng),
        20,
      );
      const nearbyStop =
        nearby.stops.find(
          (item) =>
            item.physicalStId === args.physicalStId ||
            item.sId === station.sId,
        ) ?? nearby.stops[0];
      for (const line of nearbyStop?.lines ?? []) {
        if (!line.lineId || !missingNames.has(line.name.trim())) continue;
        if (lines.some((item) => item.lineId === line.lineId)) continue;
        lines.push({
          lineId: line.lineId,
          name: line.name,
          direction: line.direction,
          startSn: "",
          endSn: line.endSn,
          ...(line.firstTime ? { firstTime: line.firstTime } : {}),
          ...(line.lastTime ? { lastTime: line.lastTime } : {}),
          ...(line.targetOrder != null
            ? { targetOrder: line.targetOrder }
            : {}),
          ...(line.targetStationId
            ? { targetStationId: line.targetStationId }
            : {}),
          buses: line.buses,
        });
      }
    } catch (error) {
      warnings.push({
        stage: "stop_detail",
        message: `Nearby fallback failed: ${errorMessage(error)}`,
      });
    }
  }

  const stationInfo: StopBoardStation = {
    sId: station.sId,
    sn: station.sn,
    lat: station.lat,
    lng: station.lng,
    ...(station.distance != null ? { distance: station.distance } : {}),
    physicalStId: args.physicalStId,
    directionCount: lines.length,
    platforms: detail.stations.length,
    metros: station.metros,
  };

  await emit({
    type: "station",
    at: new Date().toISOString(),
    station: stationInfo,
    rawStopDetail,
    directions: lines.map((line) => ({
      lineId: line.lineId,
      name: line.name,
      direction: line.direction,
      ...(line.targetOrder != null ? { targetOrder: line.targetOrder } : {}),
      ...(line.targetStationId
        ? { targetStationId: line.targetStationId }
        : {}),
      startSn: line.startSn,
      endSn: line.endSn,
      ...(line.firstTime ? { firstTime: line.firstTime } : {}),
      ...(line.lastTime ? { lastTime: line.lastTime } : {}),
      ...(line.price ? { price: line.price } : {}),
      vehicles: fallbackVehicles(line),
    })),
  });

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

  const lineDetailPromise = Promise.allSettled(
    lines.map(async (line) => {
      const raw = await fetchLineDetailRaw(
        args.cityId,
        line.lineId,
        args.lat,
        args.lng,
      );
      return { raw, lean: reshapeLineDetail(raw) };
    }),
  );
  const routePromise = Promise.allSettled(
    lines.map(async (line) => ({
      lineId: line.lineId,
      raw: await fetchLineRouteRaw(args.cityId, line.lineId),
    })),
  );
  const refreshPromise = Promise.allSettled(
    refreshBatches.map(async (lineStn) => {
      const raw = await fetchRefreshRaw(args.cityId, lineStn);
      return { raw, lean: reshapeRefresh(raw) };
    }),
  );

  const refreshResults = await refreshPromise;
  const refreshed = new Map<string, RefreshLine>();
  const rawRefreshes: RawRefreshResponse[] = [];
  let failedRefreshBatches = 0;
  refreshResults.forEach((result, index) => {
    if (result.status === "fulfilled") {
      rawRefreshes.push(result.value.raw);
      for (const item of result.value.lean.lines) {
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
  await emit({
    type: "realtime",
    at: new Date().toISOString(),
    directions: lines.map((line) => ({
      lineId: line.lineId,
      vehicles: refreshed.get(line.lineId)?.buses ?? fallbackVehicles(line),
    })),
    rawRefresh: rawRefreshes,
  });

  const lineDetailResults = await lineDetailPromise;
  const lineDetails = new Map<string, LeanLineDetail>();
  const rawLineDetails = new Map<string, RawLineDetailResponse>();
  lineDetailResults.forEach((result, index) => {
    const line = lines[index];
    if (result.status === "fulfilled") {
      lineDetails.set(line.lineId, result.value.lean);
      rawLineDetails.set(line.lineId, result.value.raw);
    } else {
      warnings.push({
        stage: "line_detail",
        lineId: line.lineId,
        message: errorMessage(result.reason),
      });
    }
  });
  await emit({
    type: "routes",
    at: new Date().toISOString(),
    directions: lines.map((line) => {
      const lineDetail = lineDetails.get(line.lineId);
      return {
        lineId: line.lineId,
        lineNo: lineDetail?.line.lineNo || null,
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
        ...(lineDetail?.preArrivalTime
          ? { preArrivalTime: lineDetail.preArrivalTime }
          : {}),
        ...(lineDetail?.depDesc ? { depDesc: lineDetail.depDesc } : {}),
        routeStations: lineDetail?.stations ?? [],
        reverseDirection: lineDetail?.reverseDirection ?? null,
        rawLineDetail: rawLineDetails.get(line.lineId) ?? null,
      };
    }),
  });

  const routeResults = await routePromise;
  const rawRoutes = new Map<string, RawLineRouteResponse>();
  let failedRoutes = 0;
  routeResults.forEach((result, index) => {
    const line = lines[index];
    if (result.status === "fulfilled") {
      rawRoutes.set(line.lineId, result.value.raw);
    } else {
      failedRoutes++;
      warnings.push({
        stage: "route",
        lineId: line.lineId,
        message: errorMessage(result.reason),
      });
    }
  });
  await emit({
    type: "route",
    at: new Date().toISOString(),
    directions: lines.map((line) => ({
      lineId: line.lineId,
      rawRoute: rawRoutes.get(line.lineId) ?? null,
    })),
  });

  const timetableJobs: Array<{
    lineId: string;
    promise: Promise<{ raw: RawTimetableResponse; lean: LeanTimetable }>;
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
      promise: (async () => {
        const raw = await fetchTimetableRaw({
          cityId: args.cityId,
          lineId: line.lineId,
          lineNo,
          direction: String(line.direction) as "0" | "1",
        });
        return { raw, lean: reshapeTimetable(raw) };
      })(),
    });
  }

  const timetableResults = await Promise.allSettled(
    timetableJobs.map((job) => job.promise),
  );
  const timetables = new Map<string, LeanTimetable>();
  const rawTimetables = new Map<string, RawTimetableResponse>();
  let failedTimetables = 0;
  timetableResults.forEach((result, index) => {
    const lineId = timetableJobs[index].lineId;
    if (result.status === "fulfilled") {
      timetables.set(lineId, result.value.lean);
      rawTimetables.set(lineId, result.value.raw);
    } else {
      failedTimetables++;
      warnings.push({
        stage: "timetable",
        lineId,
        message: errorMessage(result.reason),
      });
    }
  });
  await emit({
    type: "timetables",
    at: new Date().toISOString(),
    directions: lines.map((line) => {
      const timetable = timetables.get(line.lineId) ?? null;
      return {
        lineId: line.lineId,
        timetable,
        hasTimetable:
          timetable?.timeTableType === 1 &&
          Array.isArray(timetable.timetable) &&
          timetable.timetable.length > 0,
        rawTimetable: rawTimetables.get(line.lineId) ?? null,
      };
    }),
  });

  const directions = lines.map<StopBoardDirection>((line) => {
    const lineDetail = lineDetails.get(line.lineId);
    const timetable = timetables.get(line.lineId) ?? null;
    const refresh = refreshed.get(line.lineId);
    const vehicles = refresh?.buses ?? fallbackVehicles(line);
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
      ...(lineDetail?.preArrivalTime
        ? { preArrivalTime: lineDetail.preArrivalTime }
        : {}),
      ...(lineDetail?.depDesc ? { depDesc: lineDetail.depDesc } : {}),
      routeStations: lineDetail?.stations ?? [],
      reverseDirection: lineDetail?.reverseDirection ?? null,
      vehicles,
      timetable,
      hasTimetable,
      ...(rawLineDetails.get(line.lineId)
        ? { rawLineDetail: rawLineDetails.get(line.lineId) }
        : {}),
      ...(rawRoutes.get(line.lineId)
        ? { rawRoute: rawRoutes.get(line.lineId) }
        : {}),
      ...(rawTimetables.get(line.lineId)
        ? { rawTimetable: rawTimetables.get(line.lineId) }
        : {}),
    };
  });

  const timetablesWithSchedule = directions.filter(
    (direction) => direction.hasTimetable,
  ).length;

  const generatedAt = new Date().toISOString();
  const counts: StopBoardCounts = {
    directions: directions.length,
    timetablesWithSchedule,
    timetablesWithoutSchedule: directions.length - timetablesWithSchedule,
    failedLineDetails: lineDetailResults.filter(
      (result) => result.status === "rejected",
    ).length,
    failedRefreshBatches,
    failedRoutes,
    failedTimetables,
  };
  await emit({
    type: "done",
    at: generatedAt,
    counts,
    warnings,
    generatedAt,
  });

  return {
    station: stationInfo,
    directions,
    warnings,
    counts,
    generatedAt,
    rawStopDetail,
    rawRefresh: rawRefreshes,
  };
}
