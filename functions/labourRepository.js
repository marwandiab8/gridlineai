const { dateKeyEastern, extractExplicitReportDate } = require("./logClassifier");
const { normalizeProjectSlug } = require("./projectAccess");
const { LABOUR_ENTRY_FINAL_REVIEW, buildLabourLinesFromParts, normalizeLabourLines } = require("./labourActivityCodes");

const COL_LABOURERS = "labourers";
const COL_LABOUR_ENTRIES = "labourEntries";
const LABOUR_PAY_PERIOD_ANCHOR = "2026-04-25"; // Anchor date (start of a biweekly pay period).
const LABOUR_PAY_PERIOD_CONFIG = Object.freeze({
  anchorStartKey: LABOUR_PAY_PERIOD_ANCHOR,
  lengthDays: 14,
  timeZone: "America/Toronto",
  source: "gridlineai_payroll_calendar_v1",
});
const LABOUR_REGULAR_WEEKLY_HOURS = 44;
const LABOUR_REGULAR_DAILY_HOURS = 12;
const LABOUR_REGULAR_HOURS_PER_DAY = LABOUR_REGULAR_WEEKLY_HOURS / 5;
const LABOUR_MAX_BACKDATE_DAYS = 45;
const LABOUR_MAX_FUTURE_DAYS = 1;

function normalizeLabourerName(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 120);
}

function normalizeLabourEntryText(value) {
  return String(value || "")
    .replace(/\r\n/g, "\n")
    .replace(/[ \t]+\n/g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim()
    .slice(0, 2000);
}

function normalizeLabourerPhone(value) {
  return String(value || "").trim();
}

function roundLabourHours(value) {
  return Math.round(Number(value) * 100) / 100;
}

function labourMinutesFromHours(value) {
  const hours = Number(value);
  if (!Number.isFinite(hours) || hours <= 0) return 0;
  return Math.round(hours * 60);
}

function labourHoursFromStoredValue(value) {
  const minutesWorked = Number(value && value.minutesWorked);
  if (Number.isFinite(minutesWorked) && minutesWorked > 0) {
    return roundLabourHours(minutesWorked / 60);
  }
  const hours = Number(value && value.hours);
  if (Number.isFinite(hours) && hours > 0) return roundLabourHours(hours);
  return 0;
}

function normalizeLoadedLabourEntry(value) {
  const entry = value && typeof value === "object" ? { ...value } : {};
  const minutesWorkedRaw = Number(entry.minutesWorked);
  const hours = labourHoursFromStoredValue(entry);
  const minutesWorked =
    Number.isFinite(minutesWorkedRaw) && minutesWorkedRaw > 0
      ? Math.round(minutesWorkedRaw)
      : labourMinutesFromHours(hours);
  return {
    ...entry,
    hours,
    minutesWorked: minutesWorked || 0,
  };
}

function extractDurationSegments(text) {
  const raw = String(text || "").trim();
  if (!raw) return [];

  const durationRe =
    /(^|[\s\-–—,;:()])(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h(?![a-z]))(?:\s*(\d{1,2})\s*(?:minutes?|mins?|min|m(?![a-z])))?/gi;
  const segments = [];
  let match;
  while ((match = durationRe.exec(raw))) {
    const hoursPart = Number(match[2]);
    const minutesPart = match[3] == null ? 0 : Number(match[3]);
    if (!Number.isFinite(hoursPart) || hoursPart < 0) continue;
    if (!Number.isFinite(minutesPart) || minutesPart < 0 || minutesPart >= 60) continue;
    const leading = match[1] || "";
    const index = match.index + leading.length;
    const token = match[0].slice(leading.length);
    segments.push({
      hours: roundLabourHours(hoursPart + minutesPart / 60),
      index,
      length: token.length,
    });
  }
  return segments;
}

function parseSegmentedBreakdown(text) {
  const raw = String(text || "").trim();
  if (!raw) return [];

  const segments = extractDurationSegments(raw);
  if (segments.length < 2) return [];

  const parts = [];
  for (let i = 0; i < segments.length; i += 1) {
    const current = segments[i];
    const next = segments[i + 1];
    const start = current.index + current.length;
    const end = next ? next.index : raw.length;
    const task = normalizeLabourEntryText(
      raw
        .slice(start, end)
        .replace(/^[\s\-–—,;:.()]+/g, "")
        .replace(/[\s\-–—,;:.()]+$/g, "")
        .trim()
    );
    if (!Number.isFinite(current.hours) || current.hours <= 0 || !task) return [];
    parts.push({ hours: current.hours, task });
  }
  return parts;
}

/** Coded lines for an entry's work text, adding up to exactly `minutesWorked` (see labourActivityCodes). */
function buildLabourLinesFromWorkOn(workOn, minutesWorked) {
  return buildLabourLinesFromParts(parseSegmentedBreakdown(workOn), minutesWorked, workOn);
}

/** An entry's stored lines, or lines derived from its text for entries saved before activity codes. */
function labourLinesForEntry(entry) {
  if (Array.isArray(entry && entry.lines) && entry.lines.length) return entry.lines;
  return buildLabourLinesFromWorkOn(entry && entry.workOn, entry && entry.minutesWorked);
}

function parseImplicitSegmentedTail(tail, declaredHours) {
  const rawTail = String(tail || "").trim();
  const total = Number(declaredHours);
  if (!rawTail || !Number.isFinite(total) || total <= 0) return [];

  const segments = [];
  const numberRe = /(^|\s)(\d+(?:\.\d+)?)(?=\s+(?:hours?|hrs?|h\b)?\s*\S)/gi;
  let match;
  while ((match = numberRe.exec(rawTail))) {
    const before = rawTail.slice(0, match.index + match[1].length).toLowerCase();
    if (/(?:\blevel|\bfloor|\broom|\bunit|\bqty|\bquantity|\bcount|\bnumber|\bno\.?)[\s:#-]*$/i.test(before)) {
      continue;
    }
    segments.push({
      hours: Number(match[2]),
      index: match.index + match[1].length,
      length: match[2].length,
    });
  }

  if (segments.length < 2) return [];
  const sum = roundLabourHours(segments.reduce((acc, part) => acc + part.hours, 0));
  if (Math.abs(sum - total) > 0.25) return [];

  const parts = [];
  for (let i = 0; i < segments.length; i += 1) {
    const current = segments[i];
    const next = segments[i + 1];
    const start = current.index + current.length;
    const end = next ? next.index : rawTail.length;
    const task = normalizeLabourEntryText(
      rawTail
        .slice(start, end)
        .replace(/^\s*(?:hours?|hrs?|h)\b/i, "")
        .trim()
    );
    if (!Number.isFinite(current.hours) || current.hours <= 0 || !task) return [];
    parts.push({ hours: roundLabourHours(current.hours), task });
  }
  return parts;
}

function parseDateKey(value) {
  const raw = String(value || "").trim();
  const match = raw.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (!Number.isInteger(year) || !Number.isInteger(month) || !Number.isInteger(day)) return null;
  if (month < 1 || month > 12 || day < 1 || day > 31) return null;
  const date = new Date(Date.UTC(year, month - 1, day));
  if (Number.isNaN(date.getTime())) return null;
  return date;
}

function formatDateKey(date) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) return "";
  return date.toISOString().slice(0, 10);
}

function monthKeyFromDateKey(dateKey) {
  const raw = String(dateKey || "").trim();
  return /^\d{4}-\d{2}-\d{2}$/.test(raw) ? raw.slice(0, 7) : "";
}

function shiftDateKey(dateKey, deltaDays) {
  const date = parseDateKey(dateKey);
  if (!date || !Number.isFinite(deltaDays)) return "";
  date.setUTCDate(date.getUTCDate() + Number(deltaDays));
  return formatDateKey(date);
}

function diffDateKeysInDays(leftKey, rightKey) {
  const left = parseDateKey(leftKey);
  const right = parseDateKey(rightKey);
  if (!left || !right) return null;
  return Math.round((left.getTime() - right.getTime()) / 86400000);
}

function validateLabourReportDateKey(dateKey, now = new Date()) {
  const key = String(dateKey || "").trim();
  if (!key) return { ok: true, reportDateKey: null };
  const date = parseDateKey(key);
  if (!date || formatDateKey(date) !== key) {
    return { ok: false, reportDateKey: key, reason: "invalid_format" };
  }

  const todayKey = dateKeyEastern(now);
  const deltaDays = diffDateKeysInDays(key, todayKey);
  if (deltaDays == null) return { ok: false, reportDateKey: key, reason: "invalid_format" };

  if (deltaDays < -LABOUR_MAX_BACKDATE_DAYS || deltaDays > LABOUR_MAX_FUTURE_DAYS) {
    const currentYear = Number(todayKey.slice(0, 4));
    const sameMonthDayCurrentYear = `${currentYear}-${key.slice(5)}`;
    const suggestedDelta = diffDateKeysInDays(sameMonthDayCurrentYear, todayKey);
    const suggestedDateKey =
      suggestedDelta != null &&
      suggestedDelta >= -LABOUR_MAX_BACKDATE_DAYS &&
      suggestedDelta <= LABOUR_MAX_FUTURE_DAYS
        ? sameMonthDayCurrentYear
        : "";
    return {
      ok: false,
      reportDateKey: key,
      reason: deltaDays > LABOUR_MAX_FUTURE_DAYS ? "too_far_future" : "too_far_past",
      suggestedDateKey,
    };
  }

  return { ok: true, reportDateKey: key };
}

function startOfWeekFromDateKey(dateKey) {
  const date = parseDateKey(dateKey);
  if (!date) return "";
  const day = date.getUTCDay();
  const mondayOffset = day === 0 ? 6 : day - 1;
  return shiftDateKey(dateKey, -mondayOffset);
}

function weeklyKeyFromDateKey(dateKey) {
  return startOfWeekFromDateKey(dateKey);
}

function nthWeekdayOfMonthUtc(year, monthIndex, weekday, nth) {
  if (!Number.isInteger(year) || !Number.isInteger(monthIndex) || !Number.isInteger(weekday) || !Number.isInteger(nth)) {
    return null;
  }
  const first = new Date(Date.UTC(year, monthIndex, 1));
  if (Number.isNaN(first.getTime())) return null;
  const offset = (weekday - first.getUTCDay() + 7) % 7;
  first.setUTCDate(1 + offset + (nth - 1) * 7);
  return first;
}

function easterSundayUtc(year) {
  if (!Number.isInteger(year)) return null;
  const a = year % 19;
  const b = Math.floor(year / 100);
  const c = year % 100;
  const d = Math.floor(b / 4);
  const e = b % 4;
  const f = Math.floor((b + 8) / 25);
  const g = Math.floor((b - f + 1) / 3);
  const h = (19 * a + b - d - g + 15) % 30;
  const i = Math.floor(c / 4);
  const k = c % 4;
  const l = (32 + 2 * e + 2 * i - h - k) % 7;
  const m = Math.floor((a + 11 * h + 22 * l) / 451);
  const month = Math.floor((h + l - 7 * m + 114) / 31);
  const day = ((h + l - 7 * m + 114) % 31) + 1;
  return new Date(Date.UTC(year, month - 1, day));
}

function dayMultiplierFromDateKey(dateKey) {
  const date = parseDateKey(dateKey);
  if (!date) return 1;
  if (isPublicHolidayDateKey(dateKey)) return date.getUTCDay() === 0 ? 2 : 1.5;
  const day = date.getUTCDay();
  if (day === 6) return 1.5; // Saturday
  if (day === 0) return 2; // Sunday
  return 1;
}

function labourHolidayDateKeysForYear(year) {
  if (!Number.isInteger(year)) return [];
  const easterSunday = easterSundayUtc(year);
  const goodFriday = easterSunday ? new Date(easterSunday.getTime()) : null;
  if (goodFriday) goodFriday.setUTCDate(goodFriday.getUTCDate() - 2);
  const victoriaDay = new Date(Date.UTC(year, 4, 24));
  victoriaDay.setUTCDate(victoriaDay.getUTCDate() - ((victoriaDay.getUTCDay() + 6) % 7));

  return [
    formatDateKey(new Date(Date.UTC(year, 0, 1))), // New Year's Day
    formatDateKey(nthWeekdayOfMonthUtc(year, 1, 1, 3)), // Family Day
    formatDateKey(goodFriday), // Good Friday
    formatDateKey(victoriaDay), // Victoria Day
    formatDateKey(new Date(Date.UTC(year, 6, 1))), // Canada Day
    formatDateKey(nthWeekdayOfMonthUtc(year, 7, 1, 1)), // Civic Holiday
    formatDateKey(nthWeekdayOfMonthUtc(year, 8, 1, 1)), // Labour Day
    formatDateKey(nthWeekdayOfMonthUtc(year, 9, 1, 2)), // Thanksgiving Day
    formatDateKey(new Date(Date.UTC(year, 11, 25))), // Christmas Day
    formatDateKey(new Date(Date.UTC(year, 11, 26))), // Boxing Day
  ].filter(Boolean);
}

function isPublicHolidayDateKey(dateKey) {
  const date = parseDateKey(dateKey);
  if (!date) return false;
  return labourHolidayDateKeysForYear(date.getUTCFullYear()).includes(formatDateKey(date));
}

function isDoubleTimeDateKey(dateKey) {
  const key = String(dateKey || "").trim();
  if (!key) return false;
  const date = parseDateKey(key);
  if (!date) return false;
  if (date.getUTCDay() === 0) return true; // Sunday
  return false;
}

function regularHolidayCreditHoursForWeek(weekStartKey) {
  const start = String(weekStartKey || "").trim();
  if (!start) return 0;
  let credit = 0;
  for (let i = 0; i < 7; i += 1) {
    const dateKey = shiftDateKey(start, i);
    const date = parseDateKey(dateKey);
    if (!date) continue;
    const day = date.getUTCDay();
    if (day === 0 || day === 6) continue;
    if (isPublicHolidayDateKey(dateKey)) credit += LABOUR_REGULAR_HOURS_PER_DAY;
  }
  return Math.round(credit * 100) / 100;
}

function computePaidHoursForBiweekly(entries) {
  const byLabourer = groupEntriesByKey(entries, (e) => String(e.labourerName || e.labourerPhone || "Unknown"));
  let regularHours = 0;
  let overtimeHours = 0;
  let doubleTimeHours = 0;
  let totalPayUnits = 0;

  for (const [, labourerEntries] of byLabourer.entries()) {
    const byWeek = groupEntriesByKey(labourerEntries, (e) => {
      const key = String(e?.reportDateKey || "");
      return startOfWeekFromDateKey(key) || key;
    });

    for (const [weekStartKey, weekEntries] of byWeek.entries()) {
      const byDay = groupEntriesByKey(weekEntries, (e) => String(e?.reportDateKey || ""));
      let weeklyRegularCandidateHours = 0;
      let weeklyPremiumHours = 0;
      let weeklyDoubleHours = 0;

      for (const [dateKey, dayEntries] of byDay.entries()) {
        const hours = sumHours(dayEntries);
        if (!hours) continue;
        const date = parseDateKey(dateKey);
        if (!date) {
          weeklyRegularCandidateHours += hours;
          continue;
        }
        const day = date.getUTCDay();
        if (day === 0) {
          weeklyDoubleHours += hours;
          continue;
        }
        if (day === 6 || isPublicHolidayDateKey(dateKey)) {
          weeklyPremiumHours += hours;
          continue;
        }
        const dailyOtHours = Math.max(0, hours - LABOUR_REGULAR_DAILY_HOURS);
        weeklyPremiumHours += dailyOtHours;
        weeklyRegularCandidateHours += Math.max(0, hours - dailyOtHours);
      }

      const holidayCreditHours = regularHolidayCreditHoursForWeek(weekStartKey);
      const weeklyStraightTimeThreshold = Math.max(0, LABOUR_REGULAR_WEEKLY_HOURS - holidayCreditHours);
      const weeklyOtHours = Math.max(0, weeklyRegularCandidateHours - weeklyStraightTimeThreshold);
      const weeklyRegHours = Math.max(0, weeklyRegularCandidateHours - weeklyOtHours);

      regularHours += weeklyRegHours;
      overtimeHours += weeklyPremiumHours + weeklyOtHours;
      doubleTimeHours += weeklyDoubleHours;
      totalPayUnits += weeklyRegHours + (weeklyPremiumHours + weeklyOtHours) * 1.5 + weeklyDoubleHours * 2;
    }
  }

  return {
    regularHours,
    overtimeHours,
    doubleTimeHours,
    totalPayUnits,
  };
}

function biweeklyPayPeriodStartKeyFromDateKey(dateKey) {
  const date = parseDateKey(dateKey);
  const anchor = parseDateKey(LABOUR_PAY_PERIOD_ANCHOR);
  if (!date || !anchor) return "";
  const deltaDays = Math.floor((date.getTime() - anchor.getTime()) / 86400000);
  const periodIndex = Math.floor(deltaDays / 14);
  const start = new Date(anchor.getTime());
  start.setUTCDate(start.getUTCDate() + periodIndex * 14);
  return formatDateKey(start);
}

function endOfMonthFromDateKey(dateKey) {
  const date = parseDateKey(dateKey);
  if (!date) return "";
  const year = date.getUTCFullYear();
  const month = date.getUTCMonth();
  return formatDateKey(new Date(Date.UTC(year, month + 1, 0)));
}

function parseLabourHoursCommand(text) {
  const raw = String(text || "").trim();
  if (!raw) return null;

  const cleaned = extractExplicitReportDate(raw);
  let body = String(cleaned.cleanedText || raw).trim();
  const segmented = body.match(/^(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h)\b\s*([\s\S]+)$/i);
  let segmentedTail = String(segmented && segmented[2] || "").trim();
  if (segmentedTail) {
    const embeddedDate = segmentedTail.match(/^\s*(?:for\s+)?(\d{4}-\d{2}-\d{2})\b\s*[,;:\-–—]?\s*/i);
    if (embeddedDate) {
      if (!cleaned.reportDateKey) cleaned.reportDateKey = embeddedDate[1];
      segmentedTail = segmentedTail.slice(embeddedDate[0].length).trim();
    }
  }
  const startsWithBreakdown = /^(?:[-–—,;:]\s*)?\d/.test(segmentedTail);
  if (segmented && startsWithBreakdown) {
    const declaredHours = Number(segmented[1]);
    const tail = segmentedTail;
    const explicitParts = parseSegmentedBreakdown(tail);
    const implicitParts = parseImplicitSegmentedTail(tail, declaredHours);
    const implicitSum = roundLabourHours(implicitParts.reduce((total, p) => total + p.hours, 0));
    const implicitMatchesDeclared =
      implicitParts.length >= 2 && Math.abs(implicitSum - declaredHours) <= 0.25;
    const effectiveParts = implicitMatchesDeclared && implicitParts.length > explicitParts.length
      ? implicitParts
      : explicitParts.length
        ? explicitParts
        : implicitParts;
    if (effectiveParts.length) {
      const sum = effectiveParts.reduce((total, p) => total + p.hours, 0);
      const normalizedSum = roundLabourHours(sum);
      const effectiveHours =
        Number.isFinite(declaredHours) && declaredHours > 0 && Math.abs(normalizedSum - declaredHours) <= 0.25
          ? roundLabourHours(declaredHours)
          : normalizedSum;
      const workOnSource = effectiveParts.map((p) => `${p.hours}h ${p.task}`).join(" - ");
      const workOnDate = extractExplicitReportDate(workOnSource);
      const workOn = normalizeLabourEntryText(String(workOnDate.cleanedText || workOnSource).trim());
      if (workOn && effectiveHours > 0) {
        return {
          hours: effectiveHours,
          workOn,
          reportDateKey: cleaned.reportDateKey || workOnDate.reportDateKey || null,
          rawText: raw,
        };
      }
    }
  }
  const fullBreakdownParts = parseSegmentedBreakdown(body);
  if (fullBreakdownParts.length) {
    const totalHours = roundLabourHours(fullBreakdownParts.reduce((sum, part) => sum + part.hours, 0));
    const workOnSource = fullBreakdownParts.map((p) => `${p.hours}h ${p.task}`).join(" - ");
    const workOnDate = extractExplicitReportDate(workOnSource);
    const workOn = normalizeLabourEntryText(String(workOnDate.cleanedText || workOnSource).trim());
    if (workOn && totalHours > 0) {
      return {
        hours: totalHours,
        workOn,
        reportDateKey: cleaned.reportDateKey || workOnDate.reportDateKey || null,
        rawText: raw,
      };
    }
  }
  const candidates = [
    // Natural field text, e.g. "Hi Sunday April 26- total 9 H . Pumping water… Thanks Wael"
    body.match(
      /^[\s\S]*?\btotal\s+(?:of\s+)?(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h)\b[.\s:,-]*([\s\S]+)$/i,
    ),
    body.match(/^(?:labour|labor|hours?|time)\s*[:\-–—]?\s*(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h)?\s*(.+)$/i),
    body.match(/^(?:worked|work|labor(?:ed)?)\s*(?:for\s*)?(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h)?\s*(?:on\s+)?(.+)$/i),
    body.match(/^(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h)\s*(?:on\s+)?(.+)$/i),
  ];

  for (const match of candidates) {
    if (!match) continue;
    const hours = Number(match[1]);
    if (!Number.isFinite(hours) || hours <= 0) continue;
    const workOnSource = normalizeLabourEntryText(match[2]);
    const workOnDate = extractExplicitReportDate(workOnSource);
    const workOnCleaned = String(workOnDate.cleanedText || workOnSource)
      .replace(/\(\s*\d{4}-\d{2}(?:-?\d{2,3})\s*\)/g, " ")
      .replace(/\b(?:for|on|dated|date)\s+\d{4}-\d{2}(?:-?\d{2,3})\b/gi, " ")
      .replace(/\s+/g, " ")
      .trim();
    const workOn = normalizeLabourEntryText(workOnCleaned);
    if (!workOn) continue;
    return {
      hours: roundLabourHours(hours),
      workOn,
      reportDateKey: cleaned.reportDateKey || workOnDate.reportDateKey || null,
      rawText: raw,
    };
  }

  return null;
}

/**
 * Detects when a message is asking for a logged-hours total (not submitting hours).
 * Returns a range, or null to fall through to other handlers / AI.
 */
function parseLabourHoursBalanceQuery(text) {
  const raw = String(text || "")
    .replace(/\s+/g, " ")
    .trim();
  if (!raw) return null;
  if (parseLabourHoursCommand(text)) return null;

  const lower = raw.toLowerCase();

  const wantsTotal =
    /\?[\s!]*$/.test(raw) ||
    /\b(how\s+many|how\s+much)\b.*\bhours?\b/i.test(raw) ||
    /^hours?\s+for\s+/i.test(raw) ||
    /^(time|my\s+hours?)\s+for\s+/i.test(raw) ||
    /^what(?:'s|s| is)\s+my\s+(total\s+)?(hours?|time)\b/i.test(raw) ||
    /\bmy\s+hours?\b/i.test(raw) ||
    /\b(tally|check|see|show|show\s+me|text\s+me|tell\s+me|give\s+me)\b.*\b(hours?|tally|time|pay)\b/i.test(lower) ||
    /\b(hours?|time)\b.*\b(today|yesterday|last\s+week|past\s+2\s+weeks?|so\s*far|this\s*week|this\s*pay|this\s*month|the\s*week|pay|payroll|pay\s*period)\b/i.test(lower);

  if (!wantsTotal) return null;
  if (!/\b(hours?|hrs?|h\b|time|tally|pay|worked|logged)\b/i.test(lower)) {
    if (!/^(?:what|how|hours)/i.test(raw)) return null;
  }

  const exactDate = raw.match(/\b(\d{4}-\d{2}-\d{2})\b/);
  if (exactDate) return { range: exactDate[1] };
  const pastWeeks = lower.match(/\b(?:past|last)\s+(2|two)\s+weeks?\b/i);
  if (pastWeeks) return { range: "past_2_weeks" };
  if (/\blast\s+week\b/i.test(lower)) return { range: "last_week" };
  if (/\b(?:last|previous|prior)\s+(?:pay\s*)?(?:period|pay|payroll)\b/i.test(lower)) {
    return { range: "last_pay" };
  }
  if (/\byesterday\b/i.test(lower)) return { range: "yesterday" };
  if (/\b(today|so\s*far\s*today|this\s*day|right\s*now|right\s*now\s*today)\b/i.test(lower)) {
    return { range: "today" };
  }
  if (/\b(this|the)\s+week\b|weekly|since\s+monday|for\s+the\s+week\b/i.test(lower)) {
    return { range: "week" };
  }
  if (/\b(this|the)\s+month\b|monthly|for\s+the\s+month\b/i.test(lower)) {
    return { range: "month" };
  }
  if (
    /\bthis\s*pay\b|for\s*this\s*pay|for\s*pay|the\s*pay\s*period|pay\s*period|current\s*pay|bi-?weekly|payroll|paycheck|cheque/i.test(
      lower
    )
  ) {
    return { range: "pay" };
  }
  if (/\bmy\s+hours?\b/i.test(lower)) return { range: "pay" };
  if (/\b(how\s+many|how\s+much)\b.*\bhours?\b/i.test(raw)) return { range: "pay" };

  return null;
}

function parseManagementLabourTotalsQuery(text) {
  const raw = String(text || "")
    .replace(/\s+/g, " ")
    .trim();
  if (!raw) return null;
  if (parseLabourHoursCommand(text)) return null;

  const lower = raw.toLowerCase();
  const projectScope = extractManagementLabourProjectScope(raw);
  const labourerQuery = extractManagementLabourerScope(raw);
  const exactDate = raw.match(/\b(\d{4}-\d{2}-\d{2})\b/);
  const wantsAllProjects =
    /\bmy\s+all\s+projects?\b/i.test(lower) ||
    /\ball\s+(?:my\s+)?projects?\b/i.test(lower) ||
    /\bacross\s+(?:all\s+)?(?:my\s+)?projects?\b/i.test(lower) ||
    /\bon\s+(?:my\s+)?all\s+projects?\b/i.test(lower);
  const wantsAllLabourers =
    /\ball\s+labou?rers?\b/i.test(lower) ||
    /\bfor\s+all\s+labou?rers?\b/i.test(lower) ||
    /\b(entire|whole)\s+crew\b/i.test(lower) ||
    /\bevery(?:one|body)\b.*\b(hours?|time)\b/i.test(lower);
  const mentionsLabourHours =
    /\blabou?r(?:ers?)?\s+hours?\b/i.test(lower) || /\bhours?\s+labou?r(?:ers?)?\b/i.test(lower);
  const wantsCurrentProjectLabourHours = /[\?]\s*$/.test(raw) && mentionsLabourHours;
  const wantsScopedLabourHours = mentionsLabourHours && /\b(today|yesterday|last\s+week|past\s+2\s+weeks?|this\s+pay|pay\s+period|week|month|\d{4}-\d{2}-\d{2})\b/i.test(lower);
  if (
    !wantsAllLabourers &&
    !wantsAllProjects &&
    !projectScope &&
    !labourerQuery &&
    !wantsCurrentProjectLabourHours &&
    !wantsScopedLabourHours
  ) {
    return null;
  }

  const wantsExplicitLabourTotals =
    /\b(total\s+)?hours?\b/i.test(lower) ||
    /\bpay\s*period\b/i.test(lower) ||
    /\bpayroll\b/i.test(lower) ||
    /\blabou?r(?:ers?)?\b/i.test(lower) ||
    /\bworkers?\b/i.test(lower) ||
    /\bcrew\b/i.test(lower);
  const wantsHours = wantsExplicitLabourTotals || ((wantsAllLabourers || wantsAllProjects) && /\btime\b/i.test(lower));
  if (!wantsHours) return null;

  const range = exactDate ? { range: exactDate[1] } : parseLabourHoursBalanceQuery(raw);
  const resolvedRange = range && range.range ? range.range : projectScope || labourerQuery || wantsAllProjects ? "pay" : "";
  if (!resolvedRange) return null;
  return {
    range: resolvedRange,
    projectScope: projectScope || (wantsCurrentProjectLabourHours ? "this_project" : ""),
    ...(labourerQuery ? { labourerQuery } : {}),
  };
}

function parseManagementLabourBreakdownQuery(text) {
  const lower = String(text || "").toLowerCase();
  const groupBy = /\bby\s+project\b/i.test(lower)
    ? "project"
    : /\bby\s+labou?r(?:er)?\b/i.test(lower) || /\bby\s+worker\b/i.test(lower)
      ? "labourer"
      : "";
  if (!groupBy) return null;
  const wantsHours =
    /\b(total\s+)?hours?\b/i.test(lower) ||
    /\btime\b/i.test(lower) ||
    /\bpay\s*period\b/i.test(lower) ||
    /\bpayroll\b/i.test(lower);
  if (!wantsHours) return null;
  const projectScope = extractManagementLabourProjectScope(text);
  const range = parseLabourHoursBalanceQuery(text);
  const resolvedRange = range && range.range ? range.range : projectScope ? "pay" : "";
  if (!resolvedRange) return null;
  return { range: resolvedRange, groupBy, projectScope };
}

function parseManagementLabourPdfRequest(text) {
  const raw = String(text || "")
    .replace(/\s+/g, " ")
    .trim();
  if (!raw) return null;
  if (parseLabourHoursCommand(text)) return null;
  const lower = raw.toLowerCase();
  const wantsPdf =
    /\bpdf\b/i.test(lower) ||
    /\breport\b/i.test(lower) ||
    /\bsend\s+me\b/i.test(lower);
  const wantsAllLabourers =
    /\ball\s+labou?rers?\b/i.test(lower) ||
    /\bfor\s+all\s+labou?rers?\b/i.test(lower) ||
    /\b(entire|whole)\s+crew\b/i.test(lower);
  if (!wantsPdf || !wantsAllLabourers) return null;
  const range = parseLabourHoursBalanceQuery(raw);
  if (!range || !range.range) return null;
  return { range: range.range };
}

function extractManagementLabourProjectScope(text) {
  const raw = String(text || "").trim();
  if (!raw) return "";
  const lower = raw.toLowerCase();
  const explicitThisProject = lower.match(/\bfor\s+this\s+project\b/);
  if (explicitThisProject) return "this_project";
  const match = lower.match(/\bfor\s+([a-z0-9][a-z0-9-]{1,79})\b/);
  if (!match) return "";
  const candidate = normalizeProjectSlug(match[1]);
  if (!candidate) return "";
  const reserved = new Set([
    "today",
    "this",
    "the",
    "week",
    "month",
    "pay",
    "period",
    "labourers",
    "all",
    "labourer",
    "worker",
    "workers",
    "yesterday",
    "tomorrow",
    "daily",
    "ytd",
    "last",
    "previous",
    "prior",
  ]);
  if (/^\d{4}-\d{2}-\d{2}$/.test(candidate)) return "";
  if (reserved.has(candidate)) return "";
  return candidate;
}

function extractManagementLabourerScope(text) {
  const raw = String(text || "")
    .replace(/\s+/g, " ")
    .trim();
  if (!raw) return "";
  const match = raw.match(
    /\b(?:for|by)\s+(?:labou?rer|worker|employee|person)\s+([a-z][a-z.'-]*(?:\s+[a-z][a-z.'-]*){0,3})\b/i
  ) || raw.match(/\b([a-z][a-z.-]*(?:\s+[a-z][a-z.-]*){0,2})'s\s+(?:hours?|time)\b/i)
    || raw.match(/^([a-z][a-z.'-]*(?:\s+[a-z][a-z.'-]*){0,2})\s+(?:hours?|time)\b/i);
  if (!match) return "";
  const name = String(match[1] || "")
    .replace(/\b(?:today|yesterday|last|past|this|week|weeks|month|pay|period|project|projects|hours?|time)\b.*$/i, "")
    .replace(/\s+/g, " ")
    .trim();
  const reserved = new Set([
    "all",
    "crew",
    "everyone",
    "everybody",
    "labourer",
    "labourers",
    "laborer",
    "laborers",
    "worker",
    "workers",
  ]);
  const lowerName = name.toLowerCase();
  if (reserved.has(lowerName) || /^(?:can|could|give|how|list|please|send|show|tell|what|would)\b/i.test(name)) {
    return "";
  }
  return name.length >= 2 ? name : "";
}

function getDateKeyRangeForBalanceQuery(range, now = new Date()) {
  const d = now instanceof Date && !Number.isNaN(now.getTime()) ? now : new Date();
  const todayKey = dateKeyEastern(d);
  const rangeKey = String(range || "").trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(rangeKey)) {
    return { startKey: rangeKey, endKey: rangeKey, label: rangeKey };
  }
  if (rangeKey === "yesterday") {
    const yesterday = shiftDateKey(todayKey, -1) || todayKey;
    return { startKey: yesterday, endKey: yesterday, label: "yesterday" };
  }
  if (rangeKey === "last_week") {
    const currentWeekStart = startOfWeekFromDateKey(todayKey) || todayKey;
    const start = shiftDateKey(currentWeekStart, -7) || currentWeekStart;
    const end = shiftDateKey(currentWeekStart, -1) || start;
    return { startKey: start, endKey: end, label: "last week" };
  }
  if (rangeKey === "last_pay") {
    const currentPayStart = biweeklyPayPeriodStartKeyFromDateKey(todayKey) || todayKey;
    const start = shiftDateKey(currentPayStart, -14) || currentPayStart;
    const end = shiftDateKey(currentPayStart, -1) || start;
    return { startKey: start, endKey: end, label: "last pay period" };
  }
  const pastWeeks = rangeKey.match(/^past_(\d+)_weeks$/);
  if (pastWeeks) {
    const weeks = Math.max(1, Math.min(12, Number(pastWeeks[1]) || 1));
    const start = shiftDateKey(todayKey, -(weeks * 7 - 1)) || todayKey;
    return { startKey: start, endKey: todayKey, label: `past ${weeks} weeks` };
  }
  if (range === "today") {
    return { startKey: todayKey, endKey: todayKey, label: "today" };
  }
  if (range === "week") {
    const wk = startOfWeekFromDateKey(todayKey) || todayKey;
    const wEnd = shiftDateKey(wk, 6) || todayKey;
    return { startKey: wk, endKey: wEnd, label: "this week" };
  }
  if (range === "pay") {
    const start = biweeklyPayPeriodStartKeyFromDateKey(todayKey) || todayKey;
    const pEnd = shiftDateKey(start, 13) || start;
    return { startKey: start, endKey: pEnd, label: "this pay period" };
  }
  if (range === "month") {
    const mk = monthKeyFromDateKey(todayKey);
    const mStart = mk ? `${mk}-01` : todayKey;
    const mEnd = endOfMonthFromDateKey(mStart) || todayKey;
    return { startKey: mStart, endKey: mEnd, label: "this month" };
  }
  return null;
}

function formatLabourBalanceReply({
  labourerName,
  rangeLabel,
  startKey,
  endKey,
  totalHours,
  totalPaidHours,
  totalEntries,
}) {
  const w = Math.round((Number(totalHours) || 0) * 100) / 100;
  const p = Math.round((Number(totalPaidHours) || 0) * 100) / 100;
  const who = String(labourerName || "You")
    .replace(/\s+/g, " ")
    .trim() || "You";
  const rangeBits =
    startKey && endKey
      ? startKey === endKey
        ? startKey
        : `${startKey} to ${endKey}`
      : "";
  if (!Number(totalEntries) || totalEntries < 1) {
    return `${who}: no hours logged for ${rangeLabel} (${rangeBits}) yet. Text: labour 8.0 your task.`;
  }
  const same = Math.abs(w - p) < 0.01;
  const body = same ? `${w}h` : `${w}h on site, ${p}h paid (44h/week, after 12h/day, Sat/public holiday @ 1.5x, Sun @ 2x)`;
  const entryWord = totalEntries === 1 ? "entry" : "entries";
  return `${who} — ${rangeLabel} (${rangeBits}): ${body} · ${totalEntries} ${entryWord}.`;
}

function buildLabourEntryDoc(input) {
  const hours = Number(input && input.hours);
  if (!Number.isFinite(hours) || hours <= 0) {
    throw new Error("hours is required.");
  }
  const workOn = normalizeLabourEntryText(input && input.workOn);
  if (!workOn) {
    throw new Error("workOn is required.");
  }
  const reportDateKey = String(input && input.reportDateKey || "").trim() || dateKeyEastern(new Date());
  const dateValidation = validateLabourReportDateKey(reportDateKey);
  if (!dateValidation.ok) {
    throw new Error(`Invalid labour report date: ${reportDateKey}`);
  }
  const labourerName = normalizeLabourerName(input && input.labourerName);
  const labourerPhone = normalizeLabourerPhone(input && input.labourerPhone);
  const minutesWorked = labourMinutesFromHours(hours);
  // Lines chosen on the web form are kept as given; otherwise they are coded from the text where clear.
  const lines = Array.isArray(input && input.lines) && input.lines.length
    ? normalizeLabourLines(input.lines, { minutesWorked, requireCodes: true, codedBy: "labourer" })
    : buildLabourLinesFromWorkOn(workOn, minutesWorked);
  return {
    labourerName: labourerName || null,
    labourerPhone: labourerPhone || null,
    projectSlug: normalizeProjectSlug(input && input.projectSlug) || null,
    reportDateKey,
    hours: roundLabourHours(hours),
    minutesWorked,
    workOn,
    lines,
    // Final as entered: no supervisor approval. Uncoded lines still need a code before they are billed.
    review: { ...LABOUR_ENTRY_FINAL_REVIEW },
    notes: normalizeLabourEntryText(input && input.notes) || "",
    source: String(input && input.source || "dashboard").trim() || "dashboard",
    enteredByEmail: String(input && input.enteredByEmail || "").trim() || null,
    enteredByPhone: String(input && input.enteredByPhone || "").trim() || null,
  };
}

async function writeLabourEntry(db, FieldValue, input) {
  const doc = buildLabourEntryDoc(input);
  const { hours, ...storageDoc } = doc;
  const ref = await db.collection(COL_LABOUR_ENTRIES).add({
    ...storageDoc,
    createdAt: FieldValue.serverTimestamp(),
    updatedAt: FieldValue.serverTimestamp(),
  });
  return { labourEntryId: ref.id, ...doc };
}

async function loadLabourEntries(db, filters = {}) {
  const { startKey, endKey, labourerPhone, labourerName, projectSlug } = filters;
  let query = db.collection(COL_LABOUR_ENTRIES);
  const hasRange = /^\d{4}-\d{2}-\d{2}$/.test(String(startKey || "")) || /^\d{4}-\d{2}-\d{2}$/.test(String(endKey || ""));
  const start = /^\d{4}-\d{2}-\d{2}$/.test(String(startKey || "")) ? String(startKey) : null;
  const end = /^\d{4}-\d{2}-\d{2}$/.test(String(endKey || "")) ? String(endKey) : null;

  if (labourerPhone) query = query.where("labourerPhone", "==", normalizeLabourerPhone(labourerPhone));
  if (labourerName) query = query.where("labourerName", "==", normalizeLabourerName(labourerName));
  if (projectSlug) query = query.where("projectSlug", "==", normalizeProjectSlug(projectSlug));
  if (start) query = query.where("reportDateKey", ">=", start);
  if (end) query = query.where("reportDateKey", "<=", end);
  if (hasRange || start || end) query = query.orderBy("reportDateKey", "asc").orderBy("createdAt", "asc");
  else query = query.orderBy("createdAt", "desc");

  const snap = await query.limit(5000).get();
  return snap.docs.map((docSnap) => normalizeLoadedLabourEntry({ id: docSnap.id, ...docSnap.data() }));
}

function sumHours(entries) {
  return (entries || []).reduce((total, item) => total + labourHoursFromStoredValue(item), 0);
}

function groupEntriesByKey(entries, keyFn) {
  const groups = new Map();
  for (const entry of entries || []) {
    const key = keyFn(entry);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(entry);
  }
  return groups;
}

function normalizeLabourRangeKeys(startKey, endKey) {
  const start = String(startKey || "").trim();
  const end = String(endKey || "").trim();
  return {
    startKey: /^\d{4}-\d{2}-\d{2}$/.test(start) ? start : null,
    endKey: /^\d{4}-\d{2}-\d{2}$/.test(end) ? end : null,
  };
}

function buildLabourRollup(entries) {
  const sorted = [...(entries || [])].sort((a, b) => {
    const aKey = String(a.reportDateKey || "");
    const bKey = String(b.reportDateKey || "");
    if (aKey !== bKey) return aKey < bKey ? -1 : 1;
    const aCreated = a && a.createdAt && typeof a.createdAt.seconds === "number" ? a.createdAt.seconds : 0;
    const bCreated = b && b.createdAt && typeof b.createdAt.seconds === "number" ? b.createdAt.seconds : 0;
    return aCreated - bCreated;
  });
  const byDay = groupEntriesByKey(sorted, (e) => String(e.reportDateKey || dateKeyEastern(new Date())));
  const dailyTotals = [...byDay.entries()].map(([reportDateKey, dayEntries]) => ({
    reportDateKey,
    totalHours: sumHours(dayEntries),
    // Paid summaries are computed in weekly buckets to avoid pyramiding daily and weekly overtime.
    totalPaidHours: sumHours(dayEntries),
    entries: dayEntries,
  }));

  const byWeek = groupEntriesByKey(sorted, (e) => {
    const key = String(e.reportDateKey || dateKeyEastern(new Date()));
    return startOfWeekFromDateKey(key) || key;
  });
  const weeklyTotals = [...byWeek.entries()]
    .map(([weekStartKey, weekEntries]) => ({
      weekStartKey,
      weekEndKey: shiftDateKey(weekStartKey, 6) || weekStartKey,
      totalHours: sumHours(weekEntries),
      entries: weekEntries,
    }))
    .sort((a, b) => (a.weekStartKey < b.weekStartKey ? -1 : a.weekStartKey > b.weekStartKey ? 1 : 0));

  const byMonth = groupEntriesByKey(sorted, (e) => String(monthKeyFromDateKey(e.reportDateKey || "")));
  const monthlyTotals = [...byMonth.entries()]
    .map(([monthKey, monthEntries]) => ({
      monthKey,
      monthStartKey: monthKey ? `${monthKey}-01` : "",
      monthEndKey: endOfMonthFromDateKey(monthKey ? `${monthKey}-01` : "") || monthKey,
      totalHours: sumHours(monthEntries),
      entries: monthEntries,
    }))
    .sort((a, b) => (a.monthKey < b.monthKey ? -1 : a.monthKey > b.monthKey ? 1 : 0));

  const byLabourer = groupEntriesByKey(sorted, (e) => String(e.labourerName || e.labourerPhone || "Unknown"));
  const labourerTotals = [...byLabourer.entries()].map(([labourer, labourerEntries]) => ({
    labourer,
    totalHours: sumHours(labourerEntries),
    // "Paid" depends on weekly overtime and premium rules; show straight time here.
    totalPaidHours: sumHours(labourerEntries),
    entries: labourerEntries,
  }));

  const byPayPeriod = groupEntriesByKey(sorted, (e) => {
    const key = String(e.reportDateKey || dateKeyEastern(new Date()));
    return biweeklyPayPeriodStartKeyFromDateKey(key) || key;
  });
  const paidPeriodTotals = [...byPayPeriod.entries()]
    .map(([periodStartKey, periodEntries]) => {
      const paid = computePaidHoursForBiweekly(periodEntries);
      return {
        periodStartKey,
        periodEndKey: shiftDateKey(periodStartKey, 13) || periodStartKey,
        totalHours: sumHours(periodEntries),
        // Keep "paid hours" equal to actual hours to avoid misleading totals (no 2x/1.5x inflation).
        totalPaidHours: sumHours(periodEntries),
        totalPayUnits: paid.totalPayUnits,
        regularHours: paid.regularHours,
        overtimeHours: paid.overtimeHours,
        doubleTimeHours: paid.doubleTimeHours,
        entries: periodEntries,
      };
    })
    .sort((a, b) => (a.periodStartKey < b.periodStartKey ? -1 : a.periodStartKey > b.periodStartKey ? 1 : 0));

  const totalPaidHours = sumHours(sorted);
  const totalPayUnits = paidPeriodTotals.reduce((t, p) => t + (Number(p?.totalPayUnits) || 0), 0);

  return {
    totalHours: sumHours(sorted),
    totalPaidHours,
    totalPayUnits,
    totalEntries: sorted.length,
    dailyTotals,
    weeklyTotals,
    monthlyTotals,
    paidPeriodTotals,
    labourerTotals,
    entries: sorted,
  };
}

module.exports = {
  COL_LABOURERS,
  COL_LABOUR_ENTRIES,
  LABOUR_PAY_PERIOD_CONFIG,
  normalizeLabourerName,
  normalizeLabourEntryText,
  normalizeLabourerPhone,
  parseLabourHoursCommand,
  buildLabourLinesFromWorkOn,
  labourLinesForEntry,
  validateLabourReportDateKey,
  parseLabourHoursBalanceQuery,
  parseManagementLabourTotalsQuery,
  parseManagementLabourBreakdownQuery,
  parseManagementLabourPdfRequest,
  extractManagementLabourerScope,
  getDateKeyRangeForBalanceQuery,
  formatLabourBalanceReply,
  buildLabourEntryDoc,
  writeLabourEntry,
  loadLabourEntries,
  sumHours,
  labourMinutesFromHours,
  labourHoursFromStoredValue,
  normalizeLoadedLabourEntry,
  buildLabourRollup,
  normalizeLabourRangeKeys,
  monthKeyFromDateKey,
  weeklyKeyFromDateKey,
  biweeklyPayPeriodStartKeyFromDateKey,
  dayMultiplierFromDateKey,
  isPublicHolidayDateKey,
  startOfWeekFromDateKey,
  endOfMonthFromDateKey,
};
