import {
  fetchLineDetailRaw,
  fetchLineRouteRaw,
  fetchRefreshRaw,
  fetchTimetableRaw,
  type RawLineDetailResponse,
  type RawLineRouteResponse,
  type RawRefreshResponse,
  type RawTimetableBlock,
  type RawTimetableEnvelope,
  type RawTimetableResponse,
} from "./lines.js";
import {
  fetchNearbyStopsRaw,
  fetchStopDetailRaw,
  type RawLineItem,
  type RawNearbyResponse,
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

export interface StopBoardWarning {
  stage: "stop_detail" | "refresh" | "line_detail" | "route" | "timetable";
  lineId?: string;
  message: string;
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

/**
 * Every payload-bearing event carries the upstream response verbatim.
 * The server only adds routing metadata (event type, timestamp, lineId) so a
 * client can tell which request produced which raw body. Ordering, unit
 * conversion and display decisions belong to the client.
 */
export type StopBoardStreamEvent =
  | {
      type: "station";
      at: string;
      rawStopDetail: RawStopDetailResponse;
      rawNearby: RawNearbyResponse | null;
    }
  | {
      type: "realtime";
      at: string;
      rawRefresh: RawRefreshResponse[];
    }
  | {
      type: "routes";
      at: string;
      rawLineDetails: Array<{
        lineId: string;
        raw: RawLineDetailResponse | null;
      }>;
    }
  | {
      type: "route";
      at: string;
      rawRoutes: Array<{
        lineId: string;
        raw: RawLineRouteResponse | null;
      }>;
    }
  | {
      type: "timetables";
      at: string;
      rawTimetables: Array<{
        lineId: string;
        raw: RawTimetableResponse | null;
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

export interface StopBoardResult {
  counts: StopBoardCounts;
  warnings: StopBoardWarning[];
  generatedAt: string;
}

interface LineSeed {
  lineId: string;
  name: string;
  direction: number;
  targetOrder?: number;
  targetStationId?: string;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function emptyCounts(): StopBoardCounts {
  return {
    directions: 0,
    timetablesWithSchedule: 0,
    timetablesWithoutSchedule: 0,
    failedLineDetails: 0,
    failedRefreshBatches: 0,
    failedRoutes: 0,
    failedTimetables: 0,
  };
}

function timetableBlocks(raw: RawTimetableResponse): RawTimetableBlock[] {
  const value = raw.timetable;
  if (Array.isArray(value)) return value as RawTimetableBlock[];
  if (value && typeof value === "object") {
    const envelope = value as RawTimetableEnvelope;
    if (Array.isArray(envelope.timetable)) return envelope.timetable;
  }
  return [];
}

function addSeed(seeds: Map<string, LineSeed>, item: RawLineItem): void {
  const lineId = item.line?.lineId;
  if (!lineId || seeds.has(lineId)) return;
  const seed: LineSeed = {
    lineId,
    name: item.line?.name ?? "",
    direction: item.line?.direction ?? 0,
  };
  if (item.targetStation?.order != null) {
    seed.targetOrder = item.targetStation.order;
  }
  if (item.targetStation?.sId) {
    seed.targetStationId = item.targetStation.sId;
  }
  seeds.set(lineId, seed);
}

// Upstream stop detail occasionally omits a line or returns a duplicate
// station row with a stub line name and no lineId. The nearby response for the
// same physical stop is the canonical list, so merge any missing lineId from
// it. This is only used to know which lines to query — the raw responses are
// what get streamed to the client.
function collectLineSeeds(
  rawStopDetail: RawStopDetailResponse,
  rawNearby: RawNearbyResponse | null,
  physicalStId: string,
  sId: string,
): LineSeed[] {
  const seeds = new Map<string, LineSeed>();
  for (const station of rawStopDetail.stationList ?? []) {
    for (const item of station.lines ?? []) addSeed(seeds, item);
  }
  const nearSts = rawNearby?.nearSts ?? [];
  const nearbyStop =
    nearSts.find((item) => item.physicalStId === physicalStId) ??
    nearSts.find(
      (item) =>
        item.sId === sId &&
        (item.lines ?? []).some((line) => Boolean(line.line?.lineId)),
    ) ??
    nearSts.find((item) => item.sId === sId);
  for (const item of nearbyStop?.lines ?? []) addSeed(seeds, item);
  return [...seeds.values()];
}

export async function fetchStopBoard(
  args: StopBoardArgs,
  onEvent?: (event: StopBoardStreamEvent) => void | Promise<void>,
): Promise<StopBoardResult> {
  const emit = async (event: StopBoardStreamEvent): Promise<void> => {
    if (onEvent) await onEvent(event);
  };

  const rawStopDetail = await fetchStopDetailRaw(args);
  const stationRows = rawStopDetail.stationList ?? [];
  const anchor =
    stationRows.find(
      (station) =>
        station.lat != null &&
        station.lng != null &&
        (station.lines?.length ?? 0) > 0,
    ) ??
    stationRows.find(
      (station) => station.lat != null && station.lng != null,
    ) ??
    stationRows.find((station) => Boolean(station.sId) || Boolean(station.sn)) ??
    stationRows[0];

  const warnings: StopBoardWarning[] = [];

  let rawNearby: RawNearbyResponse | null = null;
  if (anchor?.lat != null && anchor?.lng != null) {
    try {
      rawNearby = await fetchNearbyStopsRaw(
        args.cityId,
        String(anchor.lat),
        String(anchor.lng),
      );
    } catch (error) {
      warnings.push({
        stage: "stop_detail",
        message: `Nearby fallback failed: ${errorMessage(error)}`,
      });
    }
  }

  await emit({
    type: "station",
    at: new Date().toISOString(),
    rawStopDetail,
    rawNearby,
  });

  const lines = collectLineSeeds(
    rawStopDetail,
    rawNearby,
    args.physicalStId,
    anchor?.sId ?? "",
  );

  if (lines.length === 0) {
    const generatedAt = new Date().toISOString();
    const counts = emptyCounts();
    await emit({ type: "done", at: generatedAt, counts, warnings, generatedAt });
    return { counts, warnings, generatedAt };
  }

  const refreshEntries: string[] = [];
  for (const line of lines) {
    if (line.targetOrder == null || !line.targetStationId) {
      warnings.push({
        stage: "refresh",
        lineId: line.lineId,
        message: "Stop detail did not provide targetOrder/targetStationId.",
      });
      continue;
    }
    refreshEntries.push(
      `${line.lineId},${line.targetStationId},,${line.targetOrder}`,
    );
  }

  const refreshBatches: string[] = [];
  for (let i = 0; i < refreshEntries.length; i += 10) {
    refreshBatches.push(refreshEntries.slice(i, i + 10).join(";"));
  }

  const lineDetailPromise = Promise.allSettled(
    lines.map((line) =>
      fetchLineDetailRaw(args.cityId, line.lineId, args.lat, args.lng),
    ),
  );
  const routePromise = Promise.allSettled(
    lines.map((line) => fetchLineRouteRaw(args.cityId, line.lineId)),
  );
  const refreshPromise = Promise.allSettled(
    refreshBatches.map((lineStn) => fetchRefreshRaw(args.cityId, lineStn)),
  );

  const refreshResults = await refreshPromise;
  const rawRefreshes: RawRefreshResponse[] = [];
  let failedRefreshBatches = 0;
  refreshResults.forEach((result, index) => {
    if (result.status === "fulfilled") {
      rawRefreshes.push(result.value);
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
    rawRefresh: rawRefreshes,
  });

  const lineDetailResults = await lineDetailPromise;
  const rawLineDetails = new Map<string, RawLineDetailResponse>();
  lineDetailResults.forEach((result, index) => {
    const line = lines[index];
    if (result.status === "fulfilled") {
      rawLineDetails.set(line.lineId, result.value);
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
    rawLineDetails: lines.map((line) => ({
      lineId: line.lineId,
      raw: rawLineDetails.get(line.lineId) ?? null,
    })),
  });

  const routeResults = await routePromise;
  const rawRoutes = new Map<string, RawLineRouteResponse>();
  let failedRoutes = 0;
  routeResults.forEach((result, index) => {
    const line = lines[index];
    if (result.status === "fulfilled") {
      rawRoutes.set(line.lineId, result.value);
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
    rawRoutes: lines.map((line) => ({
      lineId: line.lineId,
      raw: rawRoutes.get(line.lineId) ?? null,
    })),
  });

  const timetableJobs: Array<{
    lineId: string;
    promise: Promise<RawTimetableResponse>;
  }> = [];
  for (const line of lines) {
    const lineNo = rawLineDetails.get(line.lineId)?.line?.lineNo;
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
      promise: fetchTimetableRaw({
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
  const rawTimetables = new Map<string, RawTimetableResponse>();
  let failedTimetables = 0;
  timetableResults.forEach((result, index) => {
    const lineId = timetableJobs[index].lineId;
    if (result.status === "fulfilled") {
      rawTimetables.set(lineId, result.value);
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
    rawTimetables: lines.map((line) => ({
      lineId: line.lineId,
      raw: rawTimetables.get(line.lineId) ?? null,
    })),
  });

  const timetablesWithSchedule = lines.filter((line) => {
    const raw = rawTimetables.get(line.lineId);
    return (
      raw?.timeTableType === 1 &&
      raw.timetable != null &&
      timetableBlocks(raw).length > 0
    );
  }).length;

  const generatedAt = new Date().toISOString();
  const counts: StopBoardCounts = {
    directions: lines.length,
    timetablesWithSchedule,
    timetablesWithoutSchedule: lines.length - timetablesWithSchedule,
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

  return { counts, warnings, generatedAt };
}
