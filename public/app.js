import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
import {
  initializeAppCheck,
  ReCaptchaV3Provider,
  ReCaptchaEnterpriseProvider,
} from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app-check.js";
import {
  getAuth,
  GoogleAuthProvider,
  onAuthStateChanged,
  signInWithPopup,
  signOut,
} from "https://www.gstatic.com/firebasejs/10.12.2/firebase-auth.js";
import {
  getFirestore,
  collection,
  doc,
  documentId,
  query,
  orderBy,
  limit,
  onSnapshot,
  where,
} from "https://www.gstatic.com/firebasejs/10.12.2/firebase-firestore.js";
import {
  getStorage,
  ref,
  getDownloadURL,
  uploadBytes,
} from "https://www.gstatic.com/firebasejs/10.12.2/firebase-storage.js";
import { initLookaheadWeekly, readLookaheadDetails } from "./lookaheadWeekly.js?v=2026-12-15-matheson-form";
import { bindLabourReview, labourHoursCorrectionText, labourLinesSummary, renderLabourReview } from "./labour-review.js?v=2026-10-09-correct-hours";

const DEFAULT_FIREBASE_CONFIG = {
  apiKey: "AIzaSyBfUA9JCo01N53TTDzMxnqEqzYqy-RJ6qE",
  authDomain: "gridlineai.firebaseapp.com",
  projectId: "gridlineai",
  storageBucket: "gridlineai.firebasestorage.app",
  messagingSenderId: "118761010772",
  appId: "1:118761010772:web:6eee28ee3c09953de0dfc1",
};

function resolveFirebaseWebConfig(defaultConfig) {
  const runtime =
    window.FIREBASE_WEB_CONFIG && typeof window.FIREBASE_WEB_CONFIG === "object"
      ? window.FIREBASE_WEB_CONFIG
      : {};
  return {
    ...defaultConfig,
    ...runtime,
  };
}

const firebaseConfig = resolveFirebaseWebConfig(DEFAULT_FIREBASE_CONFIG);

const app = initializeApp(firebaseConfig);
function resolveAppCheckSiteKey() {
  const direct =
    (window.__FIREBASE_APPCHECK_SITE_KEY__ &&
      String(window.__FIREBASE_APPCHECK_SITE_KEY__).trim()) ||
    (window.FIREBASE_APPCHECK_SITE_KEY &&
      String(window.FIREBASE_APPCHECK_SITE_KEY).trim()) ||
    "";
  if (direct) {
    try {
      window.localStorage.setItem("firebaseAppCheckSiteKey", direct);
    } catch (_) {}
    return direct;
  }
  try {
    return String(window.localStorage.getItem("firebaseAppCheckSiteKey") || "").trim();
  } catch (_) {
    return "";
  }
}

function resolveAppCheckProvider() {
  return String(window.FIREBASE_APPCHECK_PROVIDER || "enterprise").trim().toLowerCase();
}

const appCheckSiteKey = resolveAppCheckSiteKey();
const appCheckProvider = resolveAppCheckProvider();
if (appCheckSiteKey) {
  try {
    initializeAppCheck(app, {
      provider:
        appCheckProvider === "v3" || appCheckProvider === "recaptchav3"
          ? new ReCaptchaV3Provider(appCheckSiteKey)
          : new ReCaptchaEnterpriseProvider(appCheckSiteKey),
      isTokenAutoRefreshEnabled: true,
    });
  } catch (_) {
    // Ignore duplicate initialization if already set.
  }
}
const auth = getAuth(app);
const db = getFirestore(app);
const storage = getStorage(app);

function esc(value) {
  if (value == null) return "";
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function parseDisplayDateTime(value) {
  if (value == null) return null;
  try {
    if (typeof value?.toDate === "function") return value.toDate();
    if (typeof value?.seconds === "number") return new Date(value.seconds * 1000);
    if (value instanceof Date) return value;
    if (typeof value === "number" || typeof value === "string") {
      const date = new Date(value);
      return Number.isFinite(date.getTime()) ? date : null;
    }
  } catch (_) {
    return null;
  }
  return null;
}

function fmtTime(ts, options = {}) {
  if (!ts) return "";
  try {
    const date = parseDisplayDateTime(ts);
    if (!date) return esc(String(ts));
    const locale = options.timeZone ? "en-US" : undefined;
    const formatOptions = options.timeZone ? { timeZone: String(options.timeZone) } : {};
    return date.toLocaleString(locale, formatOptions);
  } catch (_) {}
  return esc(String(ts));
}

function todayDateKeyEastern() {
  try {
    return new Intl.DateTimeFormat("en-CA", {
      timeZone: "America/New_York",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).format(new Date());
  } catch (_) {
    return new Date().toISOString().slice(0, 10);
  }
}

function parseDateKeyClient(dateKey) {
  const raw = String(dateKey || "").trim();
  const match = raw.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (!Number.isInteger(year) || !Number.isInteger(month) || !Number.isInteger(day)) return null;
  return new Date(Date.UTC(year, month - 1, day));
}

function formatDateKeyClient(date) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) return "";
  return date.toISOString().slice(0, 10);
}

function shiftDateKeyClient(dateKey, deltaDays) {
  const date = parseDateKeyClient(dateKey);
  if (!date || !Number.isFinite(deltaDays)) return "";
  date.setUTCDate(date.getUTCDate() + Number(deltaDays));
  return formatDateKeyClient(date);
}

function startOfWeekDateKeyClient(dateKey) {
  const date = parseDateKeyClient(dateKey || todayDateKeyEastern());
  if (!date) return todayDateKeyEastern();
  const day = date.getUTCDay();
  const mondayOffset = day === 0 ? 6 : day - 1;
  return shiftDateKeyClient(dateKey || todayDateKeyEastern(), -mondayOffset) || todayDateKeyEastern();
}

function startOfMonthDateKeyClient(dateKey) {
  const date = parseDateKeyClient(dateKey || todayDateKeyEastern());
  if (!date) return todayDateKeyEastern().slice(0, 8) + "01";
  return `${date.getUTCFullYear()}-${String(date.getUTCMonth() + 1).padStart(2, "0")}-01`;
}

function endOfMonthDateKeyClient(dateKey) {
  const date = parseDateKeyClient(dateKey || todayDateKeyEastern());
  if (!date) return todayDateKeyEastern();
  return formatDateKeyClient(new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)));
}

const LABOUR_PAY_PERIOD_ANCHOR_CLIENT = "2026-04-25";

function biweeklyPayPeriodStartKeyClient(dateKey) {
  const date = parseDateKeyClient(dateKey);
  const anchor = parseDateKeyClient(LABOUR_PAY_PERIOD_ANCHOR_CLIENT);
  if (!date || !anchor) return "";
  const deltaDays = Math.floor((date.getTime() - anchor.getTime()) / 86400000);
  const periodIndex = Math.floor(deltaDays / 14);
  const start = new Date(anchor.getTime());
  start.setUTCDate(start.getUTCDate() + periodIndex * 14);
  return formatDateKeyClient(start);
}

function formatHoursClient(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return "0.00";
  return n % 1 === 0 ? String(n) : n.toFixed(2).replace(/0+$/, "").replace(/\.$/, "");
}

function labourHoursFromEntryClient(value) {
  const hours = Number(value && value.hours);
  if (Number.isFinite(hours) && hours > 0) return hours;
  const minutesWorked = Number(value && value.minutesWorked);
  if (Number.isFinite(minutesWorked) && minutesWorked > 0) {
    return Math.round((minutesWorked / 60) * 100) / 100;
  }
  return 0;
}

function normalizeLabourEntryClient(value) {
  const entry = value && typeof value === "object" ? { ...value } : {};
  const hours = labourHoursFromEntryClient(entry);
  const minutesWorkedRaw = Number(entry.minutesWorked);
  const minutesWorked =
    Number.isFinite(minutesWorkedRaw) && minutesWorkedRaw > 0 ? Math.round(minutesWorkedRaw) : Math.round(hours * 60);
  return {
    ...entry,
    hours,
    minutesWorked: minutesWorked || 0,
  };
}

/** Matches server labourRepository.dayMultiplierFromDateKey (report date = calendar day). */
function dayMultiplierFromDateKeyClient(dateKey) {
  const date = parseDateKeyClient(String(dateKey || "").trim());
  if (!date) return 1;
  const year = date.getUTCFullYear();
  const month = date.getUTCMonth();
  const dayOfMonth = date.getUTCDate();
  const day = date.getUTCDay();
  const thirdMonday = 1 + ((1 - new Date(Date.UTC(year, 1, 1)).getUTCDay() + 7) % 7) + 14;
  const firstMondayAugust = 1 + ((1 - new Date(Date.UTC(year, 7, 1)).getUTCDay() + 7) % 7);
  const firstMondaySeptember = 1 + ((1 - new Date(Date.UTC(year, 8, 1)).getUTCDay() + 7) % 7);
  const secondMondayOctober = 1 + ((1 - new Date(Date.UTC(year, 9, 1)).getUTCDay() + 7) % 7) + 7;
  const easter = (() => {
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
    const easterMonth = Math.floor((h + l - 7 * m + 114) / 31) - 1;
    const easterDay = ((h + l - 7 * m + 114) % 31) + 1;
    return new Date(Date.UTC(year, easterMonth, easterDay));
  })();
  const goodFriday = new Date(easter.getTime());
  goodFriday.setUTCDate(goodFriday.getUTCDate() - 2);
  const victoriaBase = new Date(Date.UTC(year, 4, 24));
  victoriaBase.setUTCDate(victoriaBase.getUTCDate() - ((victoriaBase.getUTCDay() + 6) % 7));
  const isPublicHoliday =
    (month === 0 && dayOfMonth === 1) ||
    (month === 1 && day === 1 && dayOfMonth === thirdMonday) ||
    formatDateKeyClient(goodFriday) === formatDateKeyClient(date) ||
    formatDateKeyClient(victoriaBase) === formatDateKeyClient(date) ||
    (month === 6 && dayOfMonth === 1) ||
    (month === 7 && day === 1 && dayOfMonth === firstMondayAugust) ||
    (month === 8 && day === 1 && dayOfMonth === firstMondaySeptember) ||
    (month === 9 && day === 1 && dayOfMonth === secondMondayOctober) ||
    (month === 11 && (dayOfMonth === 25 || dayOfMonth === 26));
  if (isPublicHoliday) return day === 0 ? 2 : 1.5;
  if (day === 6) return 1.5; // Saturday
  if (day === 0) return 2; // Sunday
  return 1;
}

function sumHoursClient(entries) {
  return (entries || []).reduce((total, item) => total + labourHoursFromEntryClient(item), 0);
}

function sumWeightedPaidHoursClient(entries) {
  const raw = (entries || []).reduce((total, item) => {
    const h = labourHoursFromEntryClient(item);
    const m = dayMultiplierFromDateKeyClient(String(item && item.reportDateKey || "").trim());
    return total + h * m;
  }, 0);
  return Math.round(raw * 100) / 100;
}

function groupEntriesClient(entries, keyFn) {
  const grouped = new Map();
  for (const entry of entries || []) {
    const key = keyFn(entry);
    if (!grouped.has(key)) grouped.set(key, []);
    grouped.get(key).push(entry);
  }
  return grouped;
}

function labourerLabelClient(item) {
  return String(item?.displayName || item?.name || item?.labourerName || item?.phoneE164 || item?.phone || item?.labourerPhone || "").trim();
}

function renderLabourListItemText(item) {
  const hours = formatHoursClient(labourHoursFromEntryClient(item));
  const who = labourerLabelClient(item) || item.labourerPhone || "Unknown";
  return `${item.reportDateKey || "-"} · ${who} · ${hours}h · ${String(item.workOn || "")}`;
}

function sanitizeStorageSegment(value, fallback = "file") {
  const cleaned = String(value || "")
    .trim()
    .replace(/[^a-zA-Z0-9._-]+/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 120);
  return cleaned || fallback;
}

function normalizeLooseIsoDateClient(raw) {
  const digits = String(raw || "").replace(/\D/g, "");
  if (digits.length !== 8) return null;
  const year = digits.slice(0, 4);
  const month = digits.slice(4, 6);
  const day = digits.slice(6, 8);
  const monthNum = Number(month);
  const dayNum = Number(day);
  if (!year || monthNum < 1 || monthNum > 12 || dayNum < 1 || dayNum > 31) return null;
  return `${year}-${month.padStart(2, "0")}-${day.padStart(2, "0")}`;
}

function extractReportDateKeyClient(text) {
  const source = String(text || "");
  const patterns = [
    /\(\s*((?:19|20)\d{2}[-/]\d{2}[-/]\d{2}|(?:19|20)\d{2}[-/]?\d{4})\s*\)/i,
    /\b(?:for|on|dated)\s+((?:19|20)\d{2}[-/]\d{2}[-/]\d{2}|(?:19|20)\d{2}[-/]?\d{4})\b/i,
    /:\s*((?:19|20)\d{2}[-/]\d{2}[-/]\d{2}|(?:19|20)\d{2}[-/]?\d{4})\b/i,
  ];
  for (const pattern of patterns) {
    const match = source.match(pattern);
    if (!match) continue;
    const normalized = normalizeLooseIsoDateClient(match[1]);
    if (normalized) return normalized;
  }
  return null;
}

async function uploadFileToStorage(storagePath, file) {
  const storageRef = ref(storage, storagePath);
  await uploadBytes(storageRef, file, {
    contentType: file && file.type ? file.type : "application/octet-stream",
  });
  return {
    storagePath,
    contentType: file && file.type ? file.type : "application/octet-stream",
    fileName: file && file.name ? file.name : storagePath.split("/").pop() || "upload",
  };
}

/** Upload a look-ahead workbook where parseLookaheadScheduleCallable reads it (branding/lookahead/). */
async function uploadLookaheadFile(file) {
  if (!file) throw new Error("File is required.");
  const storagePath = [
    "branding",
    "lookahead",
    `${Date.now()}-${sanitizeStorageSegment(file.name || "lookahead.xlsx", "lookahead.xlsx")}`,
  ].join("/");
  return uploadFileToStorage(storagePath, file);
}

function blobToFile(blob, fileName, contentType) {
  return new File([blob], fileName, {
    type: contentType,
    lastModified: Date.now(),
  });
}

function formatUiError(err) {
  if (!err) return "Unknown error";
  const code = err.code ? String(err.code) : "";
  const message = err.message ? String(err.message) : String(err);
  return code ? `${code}: ${message}` : message;
}

function formatReportWeatherDebug(weatherSnapshot) {
  if (!weatherSnapshot || typeof weatherSnapshot !== "object") return "";
  if (weatherSnapshot.ok === false) {
    const reason = String(weatherSnapshot.reason || "lookup_failed").trim();
    const message = String(weatherSnapshot.message || "").trim();
    return `Weather debug: ${reason}${message ? ` - ${message}` : ""}`;
  }
  const rawDaily = weatherSnapshot.rawDaily && typeof weatherSnapshot.rawDaily === "object"
    ? weatherSnapshot.rawDaily
    : null;
  const rawBits = [];
  if (rawDaily) {
    if (rawDaily.weathercode != null) rawBits.push(`code=${rawDaily.weathercode}`);
    if (rawDaily.temperature_2m_max != null) rawBits.push(`tmax=${rawDaily.temperature_2m_max}C`);
    if (rawDaily.temperature_2m_min != null) rawBits.push(`tmin=${rawDaily.temperature_2m_min}C`);
    if (rawDaily.precipitation_sum != null) rawBits.push(`precip=${rawDaily.precipitation_sum}mm`);
    if (rawDaily.windspeed_10m_max != null) rawBits.push(`wind=${rawDaily.windspeed_10m_max}km/h`);
  }
  const summary = String(weatherSnapshot.summaryLine || "").trim();
  const location = String(weatherSnapshot.resolvedLabel || weatherSnapshot.locationQuery || "").trim();
  return [
    summary ? `Weather: ${summary}` : "",
    rawBits.length ? `Raw: ${rawBits.join(" · ")}` : "",
    location ? `Location: ${location}` : "",
  ]
    .filter(Boolean)
    .join(" | ");
}

async function readImageBitmapForUpload(file) {
  if (typeof createImageBitmap === "function") {
    return createImageBitmap(file);
  }
  const url = URL.createObjectURL(file);
  try {
    const img = await new Promise((resolve, reject) => {
      const node = new Image();
      node.onload = () => resolve(node);
      node.onerror = () => reject(new Error("Could not read image."));
      node.src = url;
    });
    return img;
  } finally {
    URL.revokeObjectURL(url);
  }
}

async function normalizeImageForPdf(file, options = {}) {
  if (!file) return file;
  const preferredType = options.preferredType || "image/jpeg";
  const quality = Number.isFinite(options.quality) ? options.quality : 0.92;
  const originalType = String(file.type || "").toLowerCase();
  if (originalType === "image/jpeg" || originalType === "image/png") return file;

  const bitmap = await readImageBitmapForUpload(file);
  const width = bitmap.width || bitmap.naturalWidth;
  const height = bitmap.height || bitmap.naturalHeight;
  if (!width || !height) {
    throw new Error("Could not read image dimensions.");
  }

  const canvas = document.createElement("canvas");
  canvas.width = width;
  canvas.height = height;
  const ctx = canvas.getContext("2d");
  ctx.fillStyle = "#ffffff";
  ctx.fillRect(0, 0, width, height);
  ctx.drawImage(bitmap, 0, 0, width, height);
  if (typeof bitmap.close === "function") bitmap.close();

  const blob = await new Promise((resolve, reject) => {
    canvas.toBlob(
      (result) => {
        if (result) resolve(result);
        else reject(new Error("Could not convert image for PDF."));
      },
      preferredType,
      quality
    );
  });

  const sourceName = String(file.name || "upload").replace(/\.[^.]+$/, "");
  const ext = preferredType === "image/png" ? "png" : "jpg";
  return blobToFile(blob, `${sourceName}.${ext}`, preferredType);
}

async function callDashboardFunction(name, payload) {
  const { getFunctions, httpsCallable } = await import(
    "https://www.gstatic.com/firebasejs/10.12.2/firebase-functions.js"
  );
  const fn = httpsCallable(getFunctions(app, "northamerica-northeast1"), name);
  const res = await fn(payload);
  return res.data;
}

async function copyTextToClipboard(text) {
  const value = String(text || "").trim();
  if (!value) throw new Error("Nothing to copy.");
  await navigator.clipboard.writeText(value);
}

async function resolveProtectedReportUrl(collectionName, reportId) {
  const data = await callDashboardFunction("createReportAccessUrlCallable", {
    collectionName,
    reportId,
  });
  return data && data.downloadURL ? String(data.downloadURL).trim() : "";
}

async function openProtectedReportAnchor(anchor, openMode = "new_tab") {
  const collectionName = anchor && anchor.getAttribute ? String(anchor.getAttribute("data-report-collection") || "").trim() : "";
  const reportId = anchor && anchor.getAttribute ? String(anchor.getAttribute("data-report-id") || "").trim() : "";
  if (!collectionName || !reportId) return false;
  const originalText = anchor.textContent;
  anchor.textContent = "Resolving PDF link...";
  anchor.setAttribute("aria-busy", "true");
  try {
    const url = await resolveProtectedReportUrl(collectionName, reportId);
    if (!url) throw new Error("Protected report URL was empty.");
    if (openMode === "same_tab") window.location.assign(url);
    else window.open(url, "_blank", "noopener");
  } catch (err) {
    setStatusError(`reportAccess: ${err?.message || err}`);
    anchor.textContent = "Open PDF failed";
    anchor.classList.add("err");
    return false;
  } finally {
    anchor.removeAttribute("aria-busy");
    if (anchor.textContent === "Resolving PDF link...") anchor.textContent = originalText;
  }
  return false;
}

window.gridlineOpenProtectedReport = (anchor) => {
  void openProtectedReportAnchor(anchor, "new_tab");
  return false;
};

const storageUrlCache = new Map();
const storageUrlInflight = new Map();
const TRANSPARENT_PIXEL =
  "data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7";

async function getCachedStorageDownloadURL(storagePath) {
  if (!storagePath) return null;
  if (storageUrlCache.has(storagePath)) return storageUrlCache.get(storagePath);
  let inflight = storageUrlInflight.get(storagePath);
  if (!inflight) {
    inflight = getDownloadURL(ref(storage, storagePath))
      .then((url) => {
        storageUrlCache.set(storagePath, url);
        return url;
      })
      .finally(() => {
        storageUrlInflight.delete(storagePath);
      });
    storageUrlInflight.set(storagePath, inflight);
  }
  return inflight;
}

let hydrateMediaScheduled = false;
function scheduleHydrateMediaThumbs() {
  if (hydrateMediaScheduled) return;
  hydrateMediaScheduled = true;
  queueMicrotask(() => {
    hydrateMediaScheduled = false;
    void hydrateAllMediaThumbs();
  });
}

const authPanelEl = document.getElementById("authPanel");
const appPanelEl = document.getElementById("appPanel");
const authSignInBtn = document.getElementById("authSignInGoogle");
const authSignOutBtn = document.getElementById("authSignOut");
const authErrorEl = document.getElementById("authError");
const adminUserLabelEl = document.getElementById("adminUserLabel");
const statusEl = document.getElementById("status");
const statusDetailEl = document.getElementById("statusDetail");
const messagesEl = document.getElementById("messages");
const voiceMessagesEl = document.getElementById("voiceMessages");
const voiceRecordingsEl = document.getElementById("voiceRecordings");
const shortcutEventsEl = document.getElementById("shortcutEvents");
const communicationFeedEl = document.getElementById("communicationFeed");
const usersEl = document.getElementById("users");
const issuesEl = document.getElementById("issues");
const summariesEl = document.getElementById("summaries");
const dailyReportsEl = document.getElementById("dailyReports");
const logEntriesEl = document.getElementById("logEntries");
const mediaEl = document.getElementById("media");
const homeTodosEl = document.getElementById("homeTodos");
const appMembersEl = document.getElementById("appMembers");
const projectNoteEditRequestsEl = document.getElementById("projectNoteEditRequests");
const mediaViewerBackdropEl = document.getElementById("mediaViewerBackdrop");
const mediaViewerCloseEl = document.getElementById("mediaViewerClose");
const mediaViewerPrevEl = document.getElementById("mediaViewerPrev");
const mediaViewerNextEl = document.getElementById("mediaViewerNext");
const mediaViewerImageEl = document.getElementById("mediaViewerImage");
const mediaViewerStatusEl = document.getElementById("mediaViewerStatus");
const mediaViewerCaptionEl = document.getElementById("mediaViewerCaption");
const mediaViewerDetailsEl = document.getElementById("mediaViewerDetails");
const mediaViewerIndexEl = document.getElementById("mediaViewerIndex");
const dashboardUsersCountEl = document.getElementById("dashboardUsersCount");
const dashboardProjectsCountEl = document.getElementById("dashboardProjectsCount");
const dashboardReportsCountEl = document.getElementById("dashboardReportsCount");
const dashboardMessagesCountEl = document.getElementById("dashboardMessagesCount");
const dashboardProjectFocusEl = document.getElementById("dashboardProjectFocus");
const dashboardRecentMessagesEl = document.getElementById("dashboardRecentMessages");
const dashboardRecentReportsEl = document.getElementById("dashboardRecentReports");
const labourersCountEl = document.getElementById("labourersCount");
const labourTodayHoursEl = document.getElementById("labourTodayHours");
const labourTodayEntriesEl = document.getElementById("labourTodayEntries");
const labourWeekHoursEl = document.getElementById("labourWeekHours");
const labourWeekEntriesEl = document.getElementById("labourWeekEntries");
const labourPayHoursEl = document.getElementById("labourPayHours");
const labourPayEntriesEl = document.getElementById("labourPayEntries");
const labourersEl = document.getElementById("labourers");
const labourEntriesEl = document.getElementById("labourEntries");
const labourReportsEl = document.getElementById("labourReports");
const iosShortcutsEnabledEl = document.getElementById("iosShortcutsEnabled");
const iosShortcutsStatusPillEl = document.getElementById("iosShortcutsStatusPill");
const iosShortcutsWebhookUrlEl = document.getElementById("iosShortcutsWebhookUrl");
const iosShortcutsTokenEl = document.getElementById("iosShortcutsToken");
const iosShortcutsCopyUrlBtn = document.getElementById("iosShortcutsCopyUrlBtn");
const iosShortcutsCopyTokenBtn = document.getElementById("iosShortcutsCopyTokenBtn");
const iosShortcutsGenerateBtn = document.getElementById("iosShortcutsGenerateBtn");
const iosShortcutsRegenerateBtn = document.getElementById("iosShortcutsRegenerateBtn");
const iosShortcutsDisableBtn = document.getElementById("iosShortcutsDisableBtn");
const iosShortcutsResultEl = document.getElementById("iosShortcutsResult");
const pageNavLinks = Array.from(document.querySelectorAll("[data-view-link]"));
const pagePanels = Array.from(document.querySelectorAll("[data-view-panel]"));
const quickViewButtons = Array.from(document.querySelectorAll("[data-view-target]"));

let appUnsubscribers = [];
let messagesCache = [];
let voiceMessagesCache = [];
let shortcutEventsCache = [];
let smsUsersCache = [];
let projectsCache = [];
let appMembersCache = [];
let issueLogsCache = [];
let summariesCache = [];
let dailyReportsCache = [];
// Reports -> Briefing & wrap-up: the member's own Docksteader briefings (functions/docksteaderBriefing.js).
const briefingCardEl = document.getElementById("briefingCard");
const briefingListEl = document.getElementById("briefingList");
const briefingViewEl = document.getElementById("briefingView");
let briefingsCache = [];
let briefingFilter = "all";
let selectedBriefingId = "";
let mediaCache = [];
let homeTodosCache = [];
let todoTaxonomyCache = [];
let logEntriesCache = [];
let projectNoteRequestsCache = [];
let labourersCache = [];
let labourEntriesCache = [];
let labourReportsCache = [];
let labourTodayCache = [];
let labourWeekCache = [];
let labourPayCache = [];
let mediaViewerItems = [];
let mediaViewerIndex = -1;
let currentAppAccess = null;
let expandedHomeTodoIds = new Set();
let expandedHomeSubTodoKeys = new Set();
let showCompletedHomeTodos = false;
let homeTodoSearchQuery = "";
let pendingNewTodoReminders = [];
let activeTodoReplyComposerKeys = new Set();
let pendingReportLink = currentRequestedReportLink();
let lastProcoreDataPayload = null;
let procoreCompaniesCache = [];
let procoreProjectsCache = [];
let selectedProcoreProject = null;

function setStatusOk(detail = "") {
  if (statusEl) statusEl.textContent = "Connected";
  if (statusDetailEl) statusDetailEl.textContent = detail;
}

function setStatusInfo(message, detail = "") {
  if (statusEl) statusEl.textContent = message;
  if (statusDetailEl) statusDetailEl.textContent = detail;
}

function setStatusError(message) {
  const rawMessage = String(message || "");
  const withHint =
    /missing or insufficient permissions/i.test(rawMessage) && !appCheckSiteKey
      ? `${rawMessage} (If Firestore App Check enforcement is ON, set FIREBASE_APPCHECK_SITE_KEY in index.html.)`
      : rawMessage;
  if (statusEl) {
    statusEl.innerHTML = `<span class="pill pill-warn">Error</span> ${esc(withHint)}`;
  }
  if (statusDetailEl) {
    statusDetailEl.textContent =
      "If this looks like a rules or index issue, deploy the updated Firebase config and refresh.";
  }
}

function normalizeProjectSlugClient(value) {
  return String(value || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 80);
}

function normalizeProjectPdfPushSettingsClient(raw) {
  const source = raw && typeof raw === "object" ? raw : {};
  return {
    enabled: source.enabled !== false,
    reportType: String(source.reportType || "").trim() === "dailySiteLog" ? "dailySiteLog" : "journal",
    scheduleTimeLocal:
      /^\d{2}:\d{2}$/.test(String(source.scheduleTimeLocal || "").trim())
        ? String(source.scheduleTimeLocal || "").trim()
        : "21:00",
    audience: String(source.audience || "").trim() === "project_users" ? "project_users" : "management",
  };
}

function describeProjectPdfPushSettingsClient(raw) {
  const settings = normalizeProjectPdfPushSettingsClient(raw);
  if (!settings.enabled) return "Nightly report push is disabled for this project.";
  const reportLabel = settings.reportType === "dailySiteLog" ? "daily site log" : "journal";
  const audienceLabel = settings.audience === "project_users" ? "all project users" : "management";
  return `This project will send the ${reportLabel} every day at ${settings.scheduleTimeLocal} to ${audienceLabel}.`;
}

function currentRequestedReportLink() {
  const params = new URLSearchParams(window.location.search || "");
  const reportId = String(params.get("reportId") || "").trim();
  if (!reportId) return null;
  return {
    reportId,
    openPdf: params.get("openPdf") === "1",
  };
}

function currentRequestedView() {
  const params = new URLSearchParams(window.location.search || "");
  const requestedQueryView = String(params.get("view") || "").trim().toLowerCase();
  const requestedHashView = String(window.location.hash || "").replace(/^#/, "").trim().toLowerCase();
  const requested = requestedHashView || requestedQueryView;
  const allowed = new Set([
    "dashboard",
    "assistant",
    "todo",
    "lookahead",
    "lookahead-update",
    "webhook",
    "communications",
    "voice",
    "messages",
    "reports",
    "approvals",
    "labour",
    "projects",
    "team",
    "procore",
    "tools",
  ]);
  return allowed.has(requested) ? requested : "dashboard";
}

function normalizeRoleClient(value) {
  const role = String(value || "").trim().toLowerCase();
  if (role === "admin" || role === "management" || role === "viewer") return role;
  return "user";
}

function roleAtLeastClient(role, minimumRole) {
  const order = ["viewer", "user", "management", "admin"];
  return order.indexOf(normalizeRoleClient(role)) >= order.indexOf(normalizeRoleClient(minimumRole));
}

function currentUserRole() {
  return normalizeRoleClient(currentAppAccess && currentAppAccess.role);
}

function currentUserEmail() {
  return auth.currentUser && auth.currentUser.email ? String(auth.currentUser.email).trim().toLowerCase() : "";
}

function currentUserCanApproveNotes() {
  if (!currentAppAccess) return false;
  if (roleAtLeastClient(currentAppAccess.role, "admin")) return true;
  return normalizeRoleClient(currentAppAccess.role) === "management" && currentAppAccess.canApproveNotes === true;
}

function currentUserAllProjects() {
  return !!(currentAppAccess && currentAppAccess.allProjects === true);
}

function currentUserProjectSlugs() {
  const raw = currentAppAccess && Array.isArray(currentAppAccess.projectSlugs) ? currentAppAccess.projectSlugs : [];
  return raw.map((slug) => normalizeProjectSlugClient(slug)).filter(Boolean);
}

function currentUserCanAccessProject(projectSlug) {
  const slug = normalizeProjectSlugClient(projectSlug);
  if (!slug) return roleAtLeastClient(currentUserRole(), "management");
  if (roleAtLeastClient(currentUserRole(), "admin")) return true;
  if (currentUserAllProjects()) return true;
  return currentUserProjectSlugs().includes(slug);
}

/**
 * Who may pick any smsUsers number on Assistant / Lookahead.
 * App-member org admins see the full list. Legacy clients without `via` keep admin=all.
 * Operator / legacy allowlist accounts use dashboard role "admin" but should not see other field phones
 * when an approved member phone exists (including operator + linked appMembers row).
 * Pure operators with no approved phone on file keep the legacy global picker.
 */
function assistantComposerShowsAllSmsUsers() {
  if (!currentAppAccess) return false;
  const via = String(currentAppAccess.via || "").trim().toLowerCase();
  const role = normalizeRoleClient(currentAppAccess.role);
  const approved = String(currentAppAccess.approvedPhoneE164 || "").trim();
  if (via === "app-member" && role === "admin") return true;
  if (!via && role === "admin") return true;
  if ((via === "custom-claim" || via === "firestore-allowlist") && !approved) return true;
  return false;
}

function userProjectSlugs(user) {
  const out = [];
  const raw = Array.isArray(user?.projectSlugs) ? user.projectSlugs : [];
  for (const value of raw) {
    const slug = normalizeProjectSlugClient(value);
    if (slug && !out.includes(slug)) out.push(slug);
  }
  const active = normalizeProjectSlugClient(user?.activeProjectSlug);
  if (active && !out.includes(active)) out.unshift(active);
  return out;
}

function findUserByPhone(phoneE164) {
  const target = String(phoneE164 || "").trim();
  return smsUsersCache.find((user) => String(user.phoneE164 || user.id || "").trim() === target) || null;
}

/** smsUsers row, or synthetic member context when the approved phone is not in cache yet. */
function resolveSmsUserForAssistant(phoneE164) {
  const phone = String(phoneE164 || "").trim();
  if (!phone) return null;
  const cached = findUserByPhone(phoneE164);
  if (cached) return cached;
  if (assistantComposerShowsAllSmsUsers()) return null;
  const approved = String(currentAppAccess?.approvedPhoneE164 || "").trim();
  if (!approved || phone !== approved) return null;
  const synthetic = syntheticSmsUserForDailyPdf();
  if (synthetic && String(synthetic.phoneE164 || "").trim() === phone) return synthetic;
  return null;
}

function currentUserManagedProjectSlugs() {
  if (roleAtLeastClient(currentUserRole(), "admin")) {
    return projectsCache
      .map((project) => normalizeProjectSlugClient(project.slug || project.id))
      .filter(Boolean);
  }
  return currentUserProjectSlugs().slice(0, 10);
}

function currentUserScopedProjectKeys() {
  const expanded = [];
  const merged = Array.isArray(currentAppAccess?.projectSlugs) ? currentAppAccess.projectSlugs : [];
  const raw = Array.isArray(currentAppAccess?.rawProjectSlugs) ? currentAppAccess.rawProjectSlugs : [];
  for (const value of [...merged, ...raw]) {
    const direct = String(value || "").trim();
    if (direct && !expanded.includes(direct)) expanded.push(direct);
    const normalized = normalizeProjectSlugClient(direct);
    if (normalized && !expanded.includes(normalized)) expanded.push(normalized);
  }
  return expanded.slice(0, 20);
}

function getAccessibleProjectsForUser(user) {
  if (!user) return [];
  const phoneE164 = String(user.phoneE164 || user.id || "").trim();
  const legacySlugs = userProjectSlugs(user);
  return projectsCache
    .filter((project) => {
      const slug = normalizeProjectSlugClient(project.slug || project.id);
      if (!slug) return false;
      const ownerPhoneE164 = String(project.ownerPhoneE164 || "").trim();
      if (ownerPhoneE164) return ownerPhoneE164 === phoneE164;
      return legacySlugs.includes(slug);
    })
    .sort((a, b) =>
      String(a.name || a.slug || a.id || "").localeCompare(String(b.name || b.slug || b.id || ""))
    );
}

function getActiveProjectRecordForUser(user) {
  if (!user) return null;
  const activeSlug = normalizeProjectSlugClient(user.activeProjectSlug);
  if (!activeSlug) return null;
  return (
    getAccessibleProjectsForUser(user).find(
      (project) => normalizeProjectSlugClient(project.slug || project.id) === activeSlug
    ) || null
  );
}

function refreshDailyPdfProjectOptions(user) {
  const list = document.getElementById("dailyPdfProjectOptions");
  if (!list) return;
  list.innerHTML = "";
  for (const project of getAccessibleProjectsForUser(user)) {
    const slug = normalizeProjectSlugClient(project.slug || project.id);
    if (!slug) continue;
    const option = document.createElement("option");
    option.value = slug;
    option.label = `${project.name || slug} (${slug})`;
    list.appendChild(option);
  }
}

async function maybeOpenPendingReportLink() {
  if (!pendingReportLink || !dailyReportsEl) return;
  const report = dailyReportsCache.find((item) => item.id === pendingReportLink.reportId);
  if (!report) return;
  applyView("reports");
  if (appPanelEl) appPanelEl.dataset.activeView = "reports";
  const rows = Array.from(dailyReportsEl.querySelectorAll("[data-report-id]"));
  for (const row of rows) row.classList.remove("report-row-highlight");
  const row = rows.find((item) => item.getAttribute("data-report-id") === pendingReportLink.reportId);
  if (row) {
    row.classList.add("report-row-highlight");
    row.scrollIntoView({ block: "center", behavior: "smooth" });
  }
  if (pendingReportLink.openPdf) {
    try {
      const url = await resolveProtectedReportUrl("dailyReports", report.id);
      if (url) {
        pendingReportLink = null;
        window.location.assign(url);
        return;
      }
    } catch (_) {}
  }
  pendingReportLink = null;
}

function placeholderMiniList(message) {
  return `<div class="mini-item empty">${esc(message)}</div>`;
}

function formatTodoStatusLabel(status) {
  const raw = String(status || "open").trim().toLowerCase();
  if (raw === "inprogress") return "In Progress";
  if (raw === "completed") return "Completed";
  return "Open";
}

function homeSubTodoKey(todoId, subTodoId) {
  return `${String(todoId || "").trim()}::${String(subTodoId || "").trim()}`;
}

function todoStatusClass(status) {
  const raw = String(status || "open").trim().toLowerCase();
  if (raw === "inprogress") return "status-inprogress";
  if (raw === "completed") return "status-completed";
  return "status-open";
}

function renderTodoStatusOptions(currentStatus) {
  const selected = String(currentStatus || "open").trim().toLowerCase();
  return ["open", "inprogress", "completed"]
    .map((status) => `<option value="${status}"${selected === status ? " selected" : ""}>${esc(formatTodoStatusLabel(status))}</option>`)
    .join("");
}

function formatTodoPriorityLabel(priority) {
  const raw = String(priority || "").trim().toLowerCase();
  if (raw === "p1") return "Priority 1";
  if (raw === "p2") return "Priority 2";
  if (raw === "p3") return "Priority 3";
  if (raw === "p4") return "Priority 4";
  return "No priority";
}

function renderTodoPriorityOptions(currentPriority) {
  const selected = String(currentPriority || "").trim().toLowerCase();
  return [
    { value: "", label: "No priority" },
    { value: "p1", label: "Priority 1" },
    { value: "p2", label: "Priority 2" },
    { value: "p3", label: "Priority 3" },
    { value: "p4", label: "Priority 4" },
  ]
    .map((item) => `<option value="${item.value}"${selected === item.value ? " selected" : ""}>${esc(item.label)}</option>`)
    .join("");
}

function formatTodoRecurrenceLabel(recurrence) {
  const mode = String(recurrence?.mode || "none").trim().toLowerCase();
  if (mode === "every_day") return "Every day";
  if (mode === "every_week") return "Every week";
  if (mode === "every_month") return "Every month";
  if (mode === "every_year") return "Every year";
  if (mode === "weekdays") return "Weekdays";
  if (mode === "custom") return recurrence?.customText ? `Custom: ${recurrence.customText}` : "Custom";
  return "None";
}

function renderTodoRecurrenceOptions(currentMode) {
  const selected = String(currentMode || "none").trim().toLowerCase();
  return [
    ["none", "None"],
    ["every_day", "Every day"],
    ["weekdays", "Weekdays"],
    ["every_week", "Every week"],
    ["every_month", "Every month"],
    ["every_year", "Every year"],
    ["custom", "Custom"],
  ]
    .map(([value, label]) => `<option value="${value}"${selected === value ? " selected" : ""}>${esc(label)}</option>`)
    .join("");
}

function formatTodoListText(list) {
  return Array.isArray(list) ? list.join(", ") : "";
}

function normalizeTodoTokenListClient(value) {
  const source = Array.isArray(value)
    ? value
    : String(value || "")
        .split(",");
  const out = [];
  for (const item of source) {
    const clean = String(item || "")
      .trim()
      .replace(/^@+/, "")
      .toLowerCase()
      .replace(/[^a-z0-9._-]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 40);
    if (clean && !out.includes(clean)) out.push(clean);
    if (out.length >= 20) break;
  }
  return out;
}

function formatTodoTagList(list) {
  return Array.isArray(list) ? list.map((item) => `@${item}`).join(", ") : "";
}

function formatReminderList(list) {
  if (!Array.isArray(list) || !list.length) return "-";
  return list.map((item) => formatTodoMoment(item)).join(" | ");
}

function renderReminderEditor(reminders, attrs = {}) {
  const rows = Array.isArray(reminders) ? reminders.filter(Boolean) : [];
  const todoId = String(attrs.todoId || "").trim();
  const subTodoId = String(attrs.subTodoId || "").trim();
  const scope = subTodoId ? "subtodo" : "todo";
  const extra = subTodoId ? ` data-subtodo-id="${esc(subTodoId)}"` : "";
  const listMarkup = rows.length
    ? rows
        .map(
          (item) => `
            <span class="todo-chip">
              <span>${esc(formatTodoMoment(item))}</span>
              <button type="button" data-home-${scope}-reminder-remove="${esc(todoId)}" data-reminder-value="${esc(String(item))}"${extra}>x</button>
            </span>`
        )
        .join("")
    : '<span class="muted small">No reminders set.</span>';
  return `
    <div class="todo-reminder-editor">
      <div class="todo-reminder-list">${listMarkup}</div>
      <div class="todo-reminder-add-row">
        <input type="datetime-local" class="project-manager-input" data-home-${scope}-reminder-input="${esc(todoId)}"${extra} />
        <button type="button" class="btn-secondary" data-home-${scope}-reminder-add="${esc(todoId)}"${extra}>Add reminder</button>
      </div>
    </div>`;
}

function todoMatchesSearch(todo, query) {
  const raw = String(query || "").trim().toLowerCase();
  if (!raw) return true;
  const labels = Array.isArray(todo?.labels) ? todo.labels.map((item) => String(item || "").toLowerCase()) : [];
  const tags = Array.isArray(todo?.tags) ? todo.tags.map((item) => String(item || "").toLowerCase()) : [];
  const subTodos = Array.isArray(todo?.subTodos) ? todo.subTodos : [];
  const haystack = [
    todo?.taskText,
    todo?.projectSlug,
    formatTodoListText(labels),
    formatTodoListText(tags),
    ...subTodos.map((item) => item?.text || ""),
  ]
    .join(" ")
    .toLowerCase();
  const tokens = raw.split(/\s+/).filter(Boolean);
  return tokens.every((token) => {
    if (token.startsWith("@")) return tags.includes(token.slice(1));
    if (token.startsWith("#") || token.startsWith("label:")) {
      const label = token.startsWith("label:") ? token.slice(6) : token.slice(1);
      return labels.includes(label);
    }
    return haystack.includes(token);
  });
}

function collectHomeTodoDiscoveries() {
  const labels = new Set();
  const tags = new Set();
  for (const entry of todoTaxonomyCache) {
    const kind = String(entry?.kind || "").trim().toLowerCase();
    const value = String(entry?.value || "").trim().toLowerCase();
    if (!value) continue;
    if (kind === "tag") tags.add(value);
    else if (kind === "label") labels.add(value);
  }
  for (const todo of homeTodosCache) {
    for (const label of Array.isArray(todo?.labels) ? todo.labels : []) labels.add(String(label || ""));
    for (const tag of Array.isArray(todo?.tags) ? todo.tags : []) tags.add(String(tag || ""));
    for (const subTodo of Array.isArray(todo?.subTodos) ? todo.subTodos : []) {
      for (const label of Array.isArray(subTodo?.labels) ? subTodo.labels : []) labels.add(String(label || ""));
      for (const tag of Array.isArray(subTodo?.tags) ? subTodo.tags : []) tags.add(String(tag || ""));
    }
  }
  return {
    labels: Array.from(labels).filter(Boolean).sort(),
    tags: Array.from(tags).filter(Boolean).sort(),
  };
}

function renderTodoCatalogs() {
  const labelsEl = document.getElementById("todoLabelsCatalog");
  const tagsEl = document.getElementById("todoTagsCatalog");
  if (!labelsEl || !tagsEl) return;
  const discoveries = collectHomeTodoDiscoveries();
  labelsEl.innerHTML = discoveries.labels.length
    ? discoveries.labels
        .map(
          (label) => `
            <span class="todo-chip">
              <button type="button" data-todo-search-chip="#${esc(label)}">#${esc(label)}</button>
              <button type="button" data-todo-label-remove="${esc(label)}" title="Delete label">x</button>
            </span>`
        )
        .join("")
    : '<span class="muted small">No labels yet.</span>';
  tagsEl.innerHTML = discoveries.tags.length
    ? discoveries.tags
        .map(
          (tag) => `
            <span class="todo-chip">
              <button type="button" data-todo-search-chip="@${esc(tag)}">@${esc(tag)}</button>
              <button type="button" data-todo-tag-remove="${esc(tag)}" title="Delete tag">x</button>
            </span>`
        )
        .join("")
    : '<span class="muted small">No tags yet.</span>';
}

async function removeTodoTaxonomyValue(kind, value) {
  const target = String(value || "").trim().toLowerCase();
  if (!target) return;
  await callDashboardFunction("deleteTodoTaxonomyCallable", {
    projectSlug: "home",
    kind,
    value: target,
  });
}

function renderTodoSearchHints() {
  const hintsEl = document.getElementById("todoSearchHints");
  if (!hintsEl) return;
  const discoveries = collectHomeTodoDiscoveries();
  const chips = [
    ...discoveries.tags.slice(0, 10).map((tag) => `<button type="button" class="todo-chip" data-todo-search-chip="@${esc(tag)}">@${esc(tag)}</button>`),
    ...discoveries.labels.slice(0, 8).map((label) => `<button type="button" class="todo-chip" data-todo-search-chip="#${esc(label)}">#${esc(label)}</button>`),
  ];
  hintsEl.innerHTML = chips.length ? chips.join("") : '<span class="muted small">Create labels and @tags to search faster.</span>';
}

function renderNewTodoReminderList() {
  const listEl = document.getElementById("todoCreateReminders");
  if (!listEl) return;
  listEl.innerHTML = pendingNewTodoReminders.length
    ? pendingNewTodoReminders
        .map(
          (item) => `
            <span class="todo-chip">
              <span>${esc(formatTodoMoment(item))}</span>
              <button type="button" data-create-todo-reminder-remove="${esc(String(item))}">x</button>
            </span>`
        )
        .join("")
    : '<span class="muted small">No reminders queued.</span>';
}

function todoCommentReplyKey(todoId, commentId, subTodoId = "") {
  return `${String(todoId || "").trim()}::${String(subTodoId || "").trim()}::${String(commentId || "").trim()}`;
}

function renderTodoCommentList(comments, attrs = {}, depth = 0) {
  const rows = Array.isArray(comments) ? comments : [];
  if (!rows.length && depth === 0) return '<div class="mini-item empty">No comments yet.</div>';
  return rows
    .slice()
    .reverse()
    .map((comment) => {
      const todoId = String(attrs.todoId || "").trim();
      const subTodoId = String(attrs.subTodoId || "").trim();
      const commentId = String(comment?.id || "").trim();
      const replyKey = todoCommentReplyKey(todoId, commentId, subTodoId);
      const replyOpen = activeTodoReplyComposerKeys.has(replyKey);
      const repliesMarkup = renderTodoCommentList(comment?.replies, attrs, depth + 1);
      return `
      <div class="mini-item todo-comment-item" data-comment-depth="${depth}">
        <div>${esc(comment?.text || "")}</div>
        <div class="muted small">${esc(comment?.createdByName || comment?.createdByEmail || "-")} · ${esc(formatTodoMoment(comment?.createdAt))}</div>
        ${commentId ? `<div class="todo-comment-actions"><button type="button" class="btn-secondary btn-small" data-todo-comment-reply-toggle="${esc(todoId)}" data-comment-id="${esc(commentId)}"${subTodoId ? ` data-subtodo-id="${esc(subTodoId)}"` : ""}>${replyOpen ? "Cancel" : "Reply"}</button></div>` : ""}
        ${replyOpen ? `<div class="todo-comment-row todo-comment-reply-row">
            <input type="text" class="project-manager-input" data-home-comment-reply-input="${esc(todoId)}" data-comment-id="${esc(commentId)}"${subTodoId ? ` data-subtodo-id="${esc(subTodoId)}"` : ""} placeholder="Reply to comment" maxlength="1000" />
            <button type="button" class="btn-secondary" data-home-comment-reply-add="${esc(todoId)}" data-comment-id="${esc(commentId)}"${subTodoId ? ` data-subtodo-id="${esc(subTodoId)}"` : ""}>Send reply</button>
          </div>` : ""}
        ${repliesMarkup ? `<div class="todo-comment-replies">${repliesMarkup}</div>` : ""}
      </div>`;
    })
    .join("");
}

function toDateTimeLocalValue(value) {
  if (!value) return "";
  try {
    let date = null;
    if (typeof value?.toDate === "function") date = value.toDate();
    else if (value?.seconds) date = new Date(value.seconds * 1000);
    else date = new Date(value);
    if (!date || Number.isNaN(date.getTime())) return "";
    const year = date.getFullYear();
    const month = String(date.getMonth() + 1).padStart(2, "0");
    const day = String(date.getDate()).padStart(2, "0");
    const hours = String(date.getHours()).padStart(2, "0");
    const minutes = String(date.getMinutes()).padStart(2, "0");
    return `${year}-${month}-${day}T${hours}:${minutes}`;
  } catch (_) {
    return "";
  }
}

function formatTodoMoment(value) {
  if (!value) return "-";
  try {
    if (typeof value?.toDate === "function") return value.toDate().toLocaleString();
    if (value?.seconds) return new Date(value.seconds * 1000).toLocaleString();
    const date = new Date(value);
    if (!Number.isNaN(date.getTime())) return date.toLocaleString();
  } catch (_) {}
  return esc(String(value));
}

/** The Toronto day a to-do is due ("YYYY-MM-DD"), or "" without a due date. */
function todoDueDayKey(todo) {
  if (/^\d{4}-\d{2}-\d{2}$/.test(String(todo?.dueDateKey || ""))) return todo.dueDateKey;
  const value = todo?.dueBy;
  if (!value) return "";
  const date = typeof value?.toDate === "function" ? value.toDate() : new Date(value?.seconds ? value.seconds * 1000 : value);
  if (Number.isNaN(date.getTime())) return "";
  return date.toLocaleDateString("en-CA", { timeZone: "America/Toronto" });
}

function todayTorontoKey() {
  return new Date().toLocaleDateString("en-CA", { timeZone: "America/Toronto" });
}

/** Open before done; then overdue and soonest due first, undated last; newest first among equals. */
function compareHomeTodos(a, b) {
  const doneA = String(a.status || "").toLowerCase() === "completed";
  const doneB = String(b.status || "").toLowerCase() === "completed";
  if (doneA !== doneB) return doneA ? 1 : -1;
  const dueA = todoDueDayKey(a);
  const dueB = todoDueDayKey(b);
  if (dueA !== dueB) {
    if (!dueA) return 1;
    if (!dueB) return -1;
    return dueA < dueB ? -1 : 1;
  }
  const rank = { p1: 1, p2: 2, p3: 3, p4: 4 };
  const pa = rank[String(a.priority || "").toLowerCase()] || 9;
  const pb = rank[String(b.priority || "").toLowerCase()] || 9;
  if (pa !== pb) return pa - pb;
  const ca = parseDisplayDateTime(a.createdAt)?.getTime() || 0;
  const cb = parseDisplayDateTime(b.createdAt)?.getTime() || 0;
  return cb - ca;
}

/** "From Debrief: Site meeting with ALC (Dec 10)", linked to the conversation. */
function renderTodoSourceLine(todo) {
  if (String(todo.source || "") !== "debrief") return "";
  const title = String(todo.sourceTitle || "a conversation").trim();
  const date = /^\d{4}-\d{2}-\d{2}$/.test(String(todo.sourceDate || ""))
    ? new Date(`${todo.sourceDate}T12:00:00Z`).toLocaleDateString("en-CA", { month: "short", day: "numeric", timeZone: "UTC" })
    : "";
  const url = /^https:\/\/debrief2027\.web\.app\//.test(String(todo.sourceUrl || "")) ? todo.sourceUrl : "";
  const label = `From Debrief: ${esc(title)}${date ? ` (${esc(date)})` : ""}`;
  return `<div class="todo-subtitle small todo-source">${url ? `<a href="${esc(url)}" target="_blank" rel="noopener">${label}</a>` : label}</div>`;
}

function renderHomeTodos() {
  if (!homeTodosEl) return;
  renderTodoSearchHints();
  renderTodoCatalogs();
  if (!homeTodosCache.length) {
    homeTodosEl.innerHTML =
      '<div class="row-item muted">No home todo items yet. Use the create bar above or send <code>todo fix the garage door @home by next week</code>.</div>';
    return;
  }
  const totals = homeTodosCache.reduce(
    (acc, todo) => {
      acc.total += 1;
      const status = String(todo.status || "open").trim().toLowerCase();
      if (status === "completed") acc.completed += 1;
      else if (status === "inprogress") acc.inprogress += 1;
      else acc.open += 1;
      acc.subTodos += Array.isArray(todo.subTodos) ? todo.subTodos.length : 0;
      return acc;
    },
    { total: 0, open: 0, inprogress: 0, completed: 0, subTodos: 0 }
  );
  const visibleTodos = showCompletedHomeTodos
    ? homeTodosCache
    : homeTodosCache.filter((todo) => String(todo.status || "").trim().toLowerCase() !== "completed");
  const filteredTodos = visibleTodos
    .filter((todo) => todoMatchesSearch(todo, homeTodoSearchQuery))
    .sort(compareHomeTodos);
  const todayKey = todayTorontoKey();
  const hiddenCompletedCount = showCompletedHomeTodos ? 0 : totals.completed;
  const todoCards = filteredTodos
    .map((todo, index) => {
      const status = String(todo.status || "open").trim() || "open";
      const due = String(todo.dueLabel || "").trim();
      const createdBy = String(todo.createdByName || todo.createdByPhone || "-").trim();
      const subTodos = Array.isArray(todo.subTodos) ? todo.subTodos : [];
      const tags = Array.isArray(todo.tags) ? todo.tags : [];
      const recurrence = todo.recurrence && typeof todo.recurrence === "object"
        ? todo.recurrence
        : { mode: "none", customText: "" };
      const comments = Array.isArray(todo.comments) ? todo.comments : [];
      const expanded = expandedHomeTodoIds.has(String(todo.id || "").trim());
      const dueKey = todoDueDayKey(todo);
      const overdue = !!dueKey && dueKey < todayKey && String(status).toLowerCase() !== "completed";
      const dueToday = dueKey === todayKey && String(status).toLowerCase() !== "completed";
      return `
        <article class="todo-card todo-list-card${expanded ? " is-expanded" : ""}${overdue ? " is-overdue" : ""}">
          <div class="todo-toolbar">
            <div>
              <div class="todo-pill ${esc(todoStatusClass(status))}">${esc(formatTodoStatusLabel(status))}</div>
              ${overdue ? '<div class="todo-pill todo-pill-overdue">Overdue</div>' : dueToday ? '<div class="todo-pill todo-pill-today">Due today</div>' : ""}
              ${String(todo.source || "") === "debrief" ? '<div class="todo-pill todo-pill-debrief">Debrief</div>' : ""}
              <h3 class="todo-title">${esc(todo.taskText || "")}</h3>
              ${renderTodoSourceLine(todo)}
              <div class="todo-subtitle muted small">Task ${index + 1} · ${esc(todo.projectSlug || "home")} · ${due ? `relative ${esc(due)} · ` : ""}${fmtTime(todo.createdAt)}</div>
              <div class="todo-subtitle muted small">Created by ${esc(createdBy)}</div>
            </div>
            <div class="todo-controls">
              <div class="todo-compact-meta muted small">Priority: ${esc(formatTodoPriorityLabel(todo.priority))}</div>
              <div class="todo-compact-meta muted small">Due: ${esc(formatTodoMoment(todo.dueBy))}</div>
              <div class="todo-compact-meta muted small">Sub-tasks: ${subTodos.length}</div>
              <button type="button" class="btn-secondary" data-toggle-home-todo="${esc(todo.id)}">${expanded ? "Close" : "Edit"}</button>
            </div>
          </div>
          <div class="todo-inline-stats muted small">
            <span>Comments ${comments.length}</span>
            <span>Recurrence ${esc(formatTodoRecurrenceLabel(recurrence))}</span>
            <span>${esc(formatTodoListText(todo.labels) || "No labels")}</span>
            <span>${esc(formatTodoTagList(tags) || "No tags")}</span>
          </div>
          ${
            !expanded
              ? ""
              : `
          <div class="todo-grid">
            <div class="todo-field">
              <label>Stage</label>
              <select data-home-todo-status="${esc(todo.id)}" class="project-manager-select">
                ${renderTodoStatusOptions(status)}
              </select>
            </div>
            <div class="todo-field">
              <label>Priority</label>
              <select data-home-todo-priority="${esc(todo.id)}" class="project-manager-select">
                ${renderTodoPriorityOptions(todo.priority)}
              </select>
            </div>
            <div class="todo-field">
              <label>Due by</label>
              <input type="datetime-local" class="project-manager-input" data-home-todo-dueby="${esc(todo.id)}" value="${esc(toDateTimeLocalValue(todo.dueBy))}" />
            </div>
            <div class="todo-field">
              <label>Started at</label>
              <input type="datetime-local" class="project-manager-input" data-home-todo-startedat="${esc(todo.id)}" value="${esc(toDateTimeLocalValue(todo.startedAt))}" />
            </div>
            <div class="todo-field">
              <label>Finished at</label>
              <input type="datetime-local" class="project-manager-input" data-home-todo-finishedat="${esc(todo.id)}" value="${esc(toDateTimeLocalValue(todo.finishedAt))}" />
            </div>
          </div>
          <div class="todo-grid todo-grid-wide">
            <div class="todo-field">
              <label>Recurrence</label>
              <select data-home-todo-recurrence="${esc(todo.id)}" class="project-manager-select">
                ${renderTodoRecurrenceOptions(recurrence.mode)}
              </select>
            </div>
            <div class="todo-field">
              <label>Custom recurrence</label>
              <input type="text" class="project-manager-input" data-home-todo-recurrence-custom="${esc(todo.id)}" value="${esc(recurrence.customText || "")}" placeholder="Every 2nd Tuesday" maxlength="200" />
            </div>
          </div>
          <div class="todo-grid todo-grid-wide">
            <div class="todo-field">
              <label>Labels</label>
              <input type="text" class="project-manager-input" data-home-todo-labels="${esc(todo.id)}" value="${esc(formatTodoListText(todo.labels))}" placeholder="urgent, home, garage" />
            </div>
            <div class="todo-field">
              <label>Tags</label>
              <input type="text" class="project-manager-input" data-home-todo-tags="${esc(todo.id)}" value="${esc(formatTodoTagList(todo.tags))}" placeholder="@urgent, @gate, @supplier" />
            </div>
            <div class="todo-field">
              <label>Dependencies</label>
              <input type="text" class="project-manager-input" data-home-todo-dependencies="${esc(todo.id)}" value="${esc(formatTodoListText(todo.dependencies))}" placeholder="todo id, subtodo id" />
            </div>
          </div>
          <div class="todo-section">
            <div class="todo-section-head">
              <h4 class="todo-section-title">Reminders</h4>
            </div>
            ${renderReminderEditor(todo.reminders, { todoId: todo.id })}
          </div>
          <div class="todo-insights muted small">
            <div>Started: ${esc(formatTodoMoment(todo.startedAt))} · Finished: ${esc(formatTodoMoment(todo.finishedAt))} · Due: ${esc(formatTodoMoment(todo.dueBy))}</div>
            <div>Priority: ${esc(formatTodoPriorityLabel(todo.priority))} · Recurrence: ${esc(formatTodoRecurrenceLabel(recurrence))}</div>
            <div>Labels: ${esc(formatTodoListText(todo.labels) || "-")} · Tags: ${esc(formatTodoTagList(todo.tags) || "-")} · Dependencies: ${esc(formatTodoListText(todo.dependencies) || "-")}</div>
            <div>Reminders: ${esc(formatReminderList(todo.reminders))}</div>
          </div>
          <div class="todo-section">
            <div class="todo-section-head">
              <h4 class="todo-section-title">Sub-tasks</h4>
              <span class="muted small">${subTodos.length} item${subTodos.length === 1 ? "" : "s"}</span>
            </div>
            <div class="todo-sublist">
            ${
              subTodos.length
                ? subTodos
                    .map((subTodo) => {
                      const subStatus = String(subTodo?.status || "open").trim().toLowerCase();
                      const subRecurrence = subTodo?.recurrence && typeof subTodo.recurrence === "object"
                        ? subTodo.recurrence
                        : { mode: "none", customText: "" };
                      const subTags = Array.isArray(subTodo?.tags) ? subTodo.tags : [];
                      const subExpanded = expandedHomeSubTodoKeys.has(homeSubTodoKey(todo.id, subTodo?.id));
                      return `
                        <article class="todo-card todo-subcard${subExpanded ? " is-expanded" : ""}">
                          <div class="todo-toolbar">
                            <div>
                              <div class="todo-pill ${esc(todoStatusClass(subStatus))}">${esc(formatTodoStatusLabel(subStatus))}</div>
                              <h4 class="todo-title">${esc(subTodo?.text || "")}</h4>
                            </div>
                            <div class="todo-controls">
                              <div class="todo-compact-meta muted small">Priority: ${esc(formatTodoPriorityLabel(subTodo?.priority))}</div>
                              <div class="todo-compact-meta muted small">Due: ${esc(formatTodoMoment(subTodo?.dueBy))}</div>
                              <button type="button" class="btn-secondary" data-toggle-home-subtodo="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}">${subExpanded ? "Close" : "Edit"}</button>
                            </div>
                          </div>
                          <div class="todo-inline-stats muted small">
                            <span>Comments ${Array.isArray(subTodo?.comments) ? subTodo.comments.length : 0}</span>
                            <span>Recurrence ${esc(formatTodoRecurrenceLabel(subRecurrence))}</span>
                            <span>${esc(formatTodoTagList(subTags) || "No tags")}</span>
                          </div>
                          ${
                            !subExpanded
                              ? ""
                              : `
                          <div class="todo-grid">
                            <div class="todo-field">
                              <label>Stage</label>
                              <select data-home-subtodo-status="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" class="project-manager-select">
                                ${renderTodoStatusOptions(subStatus)}
                              </select>
                            </div>
                            <div class="todo-field">
                              <label>Priority</label>
                              <select data-home-subtodo-priority="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" class="project-manager-select">
                                ${renderTodoPriorityOptions(subTodo?.priority)}
                              </select>
                            </div>
                            <div class="todo-field">
                              <label>Due by</label>
                              <input type="datetime-local" class="project-manager-input" data-home-subtodo-dueby="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(toDateTimeLocalValue(subTodo?.dueBy))}" />
                            </div>
                            <div class="todo-field">
                              <label>Started at</label>
                              <input type="datetime-local" class="project-manager-input" data-home-subtodo-startedat="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(toDateTimeLocalValue(subTodo?.startedAt))}" />
                            </div>
                            <div class="todo-field">
                              <label>Finished at</label>
                              <input type="datetime-local" class="project-manager-input" data-home-subtodo-finishedat="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(toDateTimeLocalValue(subTodo?.finishedAt))}" />
                            </div>
                          </div>
                          <div class="todo-grid todo-grid-wide">
                            <div class="todo-field">
                              <label>Recurrence</label>
                              <select data-home-subtodo-recurrence="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" class="project-manager-select">
                                ${renderTodoRecurrenceOptions(subRecurrence.mode)}
                              </select>
                            </div>
                            <div class="todo-field">
                              <label>Custom recurrence</label>
                              <input type="text" class="project-manager-input" data-home-subtodo-recurrence-custom="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(subRecurrence.customText || "")}" placeholder="Every 2nd Tuesday" maxlength="200" />
                            </div>
                          </div>
                          <div class="todo-grid todo-grid-wide">
                            <div class="todo-field">
                              <label>Labels</label>
                              <input type="text" class="project-manager-input" data-home-subtodo-labels="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(formatTodoListText(subTodo?.labels))}" placeholder="urgent, garage" />
                            </div>
                            <div class="todo-field">
                              <label>Tags</label>
                              <input type="text" class="project-manager-input" data-home-subtodo-tags="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(formatTodoTagList(subTodo?.tags))}" placeholder="@urgent, @garage" />
                            </div>
                            <div class="todo-field">
                              <label>Dependencies</label>
                              <input type="text" class="project-manager-input" data-home-subtodo-dependencies="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" value="${esc(formatTodoListText(subTodo?.dependencies))}" placeholder="todo id, subtodo id" />
                            </div>
                          </div>
                          <div class="todo-section">
                            <div class="todo-section-head">
                              <h5 class="todo-section-title">Reminders</h5>
                            </div>
                            ${renderReminderEditor(subTodo?.reminders, { todoId: todo.id, subTodoId: subTodo?.id || "" })}
                          </div>
                          <div class="todo-insights muted small">
                            <div>Started: ${esc(formatTodoMoment(subTodo?.startedAt))} · Finished: ${esc(formatTodoMoment(subTodo?.finishedAt))} · Due: ${esc(formatTodoMoment(subTodo?.dueBy))}</div>
                            <div>Priority: ${esc(formatTodoPriorityLabel(subTodo?.priority))} · Recurrence: ${esc(formatTodoRecurrenceLabel(subRecurrence))}</div>
                            <div>Labels: ${esc(formatTodoListText(subTodo?.labels) || "-")} · Tags: ${esc(formatTodoTagList(subTodo?.tags) || "-")} · Dependencies: ${esc(formatTodoListText(subTodo?.dependencies) || "-")}</div>
                            <div>Reminders: ${esc(formatReminderList(subTodo?.reminders))}</div>
                          </div>
                          <div class="todo-section">
                            <div class="todo-section-head">
                              <h5 class="todo-section-title">Comments</h5>
                            </div>
                            <div class="todo-comment-list">${renderTodoCommentList(subTodo?.comments, { todoId: todo.id, subTodoId: subTodo?.id || "" })}</div>
                          </div>
                          <div class="todo-comment-row">
                            <input type="text" class="project-manager-input" data-home-subtodo-comment-input="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}" placeholder="Add comment" maxlength="1000" />
                            <button type="button" class="btn-secondary" data-home-subtodo-comment-add="${esc(todo.id)}" data-subtodo-id="${esc(subTodo?.id || "")}">Add comment</button>
                          </div>
                          `
                          }
                        </article>`;
                    })
                    .join("")
                : '<div class="mini-item empty">No sub-todos yet.</div>'
            }
            </div>
          </div>
          <div class="todo-section">
            <div class="todo-section-head">
              <h4 class="todo-section-title">Comments</h4>
            </div>
            <div class="todo-comment-list">${renderTodoCommentList(comments, { todoId: todo.id })}</div>
          </div>
          <div class="todo-comment-row">
            <input type="text" class="project-manager-input" data-home-todo-comment-input="${esc(todo.id)}" placeholder="Add comment" maxlength="1000" />
            <button type="button" class="btn-secondary" data-home-todo-comment-add="${esc(todo.id)}">Add comment</button>
          </div>
          <div class="todo-section">
            <div class="todo-section-head">
              <h4 class="todo-section-title">Add sub-task</h4>
            </div>
            <div class="todo-add-row">
            <input
              type="text"
              class="project-manager-input"
              data-home-subtodo-input="${esc(todo.id)}"
              placeholder="Add sub-todo"
              maxlength="300"
            />
            <input
              type="datetime-local"
              class="project-manager-input"
              data-home-subtodo-dueby-input="${esc(todo.id)}"
            />
            <button type="button" class="btn-secondary" data-home-subtodo-add="${esc(todo.id)}">Add sub-todo</button>
          </div>
          </div>
          `
          }
        </article>`;
    })
    .join("");
  const listMarkup = todoCards
    ? `<div class="todo-list">${todoCards}</div>`
    : `<div class="row-item muted">${
        hiddenCompletedCount
          ? "Completed todos are hidden. Click Show completed to see them."
          : "No todos match the current view."
      }</div>`;
  homeTodosEl.innerHTML = `
    <div class="todo-summary-strip">
      <div class="todo-summary-grid">
      <div class="todo-summary-card"><span class="todo-summary-label">Total tasks</span><strong class="todo-summary-value">${totals.total}</strong></div>
      <div class="todo-summary-card"><span class="todo-summary-label">Open</span><strong class="todo-summary-value">${totals.open}</strong></div>
      <div class="todo-summary-card"><span class="todo-summary-label">In progress</span><strong class="todo-summary-value">${totals.inprogress}</strong></div>
      <div class="todo-summary-card"><span class="todo-summary-label">Completed</span><strong class="todo-summary-value">${totals.completed}</strong></div>
      <div class="todo-summary-card"><span class="todo-summary-label">Sub-tasks</span><strong class="todo-summary-value">${totals.subTodos}</strong></div>
      </div>
      <div class="todo-summary-actions">
        <button type="button" class="btn-secondary" id="toggleCompletedTodosBtn">
          ${showCompletedHomeTodos ? "Hide completed" : `Show completed (${totals.completed})`}
        </button>
        <div class="muted small">${
          homeTodoSearchQuery
            ? `${filteredTodos.length} matching task${filteredTodos.length === 1 ? "" : "s"}`
            : hiddenCompletedCount
              ? `${hiddenCompletedCount} completed hidden`
              : "Completed tasks visible"
        }</div>
      </div>
    </div>
    ${listMarkup}
  `;
  const toggleBtn = document.getElementById("toggleCompletedTodosBtn");
  if (toggleBtn) {
    toggleBtn.addEventListener("click", () => {
      showCompletedHomeTodos = !showCompletedHomeTodos;
      renderHomeTodos();
    });
  }
}

function renderDashboard() {
  if (dashboardUsersCountEl) dashboardUsersCountEl.textContent = String(smsUsersCache.length || 0);
  if (dashboardProjectsCountEl) dashboardProjectsCountEl.textContent = String(projectsCache.length || 0);
  if (dashboardReportsCountEl) dashboardReportsCountEl.textContent = String(dailyReportsCache.length || 0);
  if (dashboardMessagesCountEl) dashboardMessagesCountEl.textContent = String(messagesCache.length || 0);

  if (dashboardProjectFocusEl) {
    dashboardProjectFocusEl.innerHTML = smsUsersCache.length
      ? smsUsersCache
          .slice(0, 5)
          .map((user) => {
            const phone = user.phoneE164 || user.id || "-";
            const activeProject = user.activeProjectSlug || "No active project";
            return `
              <div class="mini-item">
                <div class="mini-item-title">${esc(phone)}</div>
                <div class="mini-item-meta">Active project: ${esc(activeProject)}</div>
                <div class="mini-item-meta">Projects: ${esc(String(userProjectSlugs(user).length || 0))}</div>
              </div>`;
          })
          .join("")
      : placeholderMiniList("No SMS users loaded yet.");
  }

  if (dashboardRecentMessagesEl) {
    dashboardRecentMessagesEl.innerHTML = messagesCache.length
      ? messagesCache
          .slice(0, 5)
          .map((msg) => {
            const direction = msg.direction === "inbound" ? "Inbound" : "Outbound";
            const summary = String(msg.body || "").trim();
            return `
              <div class="mini-item">
                <div class="mini-item-title">${esc(direction)} · ${esc(msg.projectSlug || "no project")}</div>
                <div class="mini-item-meta">${fmtTime(msg.createdAt)}</div>
                <div>${esc(summary.slice(0, 110))}${summary.length > 110 ? "..." : ""}</div>
              </div>`;
          })
          .join("")
      : placeholderMiniList("No recent messages yet.");
  }

  if (dashboardRecentReportsEl) {
    dashboardRecentReportsEl.innerHTML = dailyReportsCache.length
      ? dailyReportsCache
          .slice(0, 5)
          .map((report) => {
            const projectLabel =
              report.projectName ||
              report.projectId ||
              (report.reportType === "journal" ? "Personal journal" : "No project");
            return `
              <div class="mini-item">
                <div class="mini-item-title">${esc(report.reportType || "dailySiteLog")} · ${esc(projectLabel)}</div>
                <div class="mini-item-meta">${fmtTime(report.createdAt)} · ${esc(report.dateKey || "")}</div>
                <div class="mini-item-meta">${report.storagePath ? "PDF ready" : "Waiting for link"}</div>
              </div>`;
          })
          .join("")
      : placeholderMiniList("No reports yet.");
  }
}

function syncProjectPhoneSelect(docs) {
  const select = document.getElementById("projectPhone");
  const createBtn = document.getElementById("projectCreateBtn");
  if (!select || !createBtn) return;
  const previous = select.value;
  select.innerHTML = "";
  if (!docs.length) {
    select.innerHTML = '<option value="">No users yet - text the Twilio number first</option>';
    createBtn.disabled = true;
    renderProjectManager();
    return;
  }
  select.appendChild(new Option("Select phone...", ""));
  for (const user of docs) {
    const phone = user.phoneE164 || user.id;
    select.appendChild(new Option(phone, phone));
  }
  if (docs.some((user) => (user.phoneE164 || user.id) === previous)) {
    select.value = previous;
  }
  createBtn.disabled = !select.value;
  renderProjectManager();
}

function syncDailyPdfPhoneSelect(docs) {
  const select = document.getElementById("dailyPdfPhone");
  const button = document.getElementById("dailyPdfBtn");
  if (!select || !button) return;
  const previous = select.value;
  select.innerHTML = "";
  if (!docs.length) {
    select.innerHTML = '<option value="">No users yet - text the Twilio number first</option>';
    button.disabled = true;
    return;
  }
  select.appendChild(new Option("Select phone...", ""));
  for (const user of docs) {
    const phone = user.phoneE164 || user.id;
    const option = new Option(`${phone} · ${user.activeProjectSlug || "no project"}`, phone);
    option.dataset.activeProject = user.activeProjectSlug || "";
    select.appendChild(option);
  }
  if (docs.some((user) => (user.phoneE164 || user.id) === previous)) {
    select.value = previous;
  }
  button.disabled = false;
  refreshDailyPdfProjectOptions(findUserByPhone(select.value));
}

function syntheticSmsUserForDailyPdf() {
  const phone = String(currentAppAccess?.approvedPhoneE164 || "").trim();
  if (!phone) return null;
  const slugs = currentUserProjectSlugs();
  return {
    phoneE164: phone,
    id: phone,
    activeProjectSlug: slugs[0] || "",
    projectSlugs: slugs,
  };
}

function assistantComposerPhoneDocsForCurrentUser(docs) {
  if (assistantComposerShowsAllSmsUsers()) {
    return Array.isArray(docs) ? docs : [];
  }
  const approved = String(currentAppAccess?.approvedPhoneE164 || "").trim();
  if (!approved) return [];
  const list = Array.isArray(docs) ? docs : [];
  const filtered = list.filter((user) => String(user.phoneE164 || user.id || "").trim() === approved);
  if (filtered.length) return filtered;
  const synthetic = syntheticSmsUserForDailyPdf();
  if (synthetic && String(synthetic.phoneE164 || "").trim() === approved) return [synthetic];
  return [];
}

function syncDailyPdfPhoneFromAccess() {
  const select = document.getElementById("dailyPdfPhone");
  const button = document.getElementById("dailyPdfBtn");
  if (!select || !button || !currentAppAccess) return;
  if (roleAtLeastClient(currentUserRole(), "admin")) return;
  const phone = String(currentAppAccess.approvedPhoneE164 || "").trim();
  if (!phone) {
    select.innerHTML =
      '<option value="">Add an approved field phone on your member record (Admin → Team) to generate PDFs.</option>';
    button.disabled = true;
    return;
  }
  select.innerHTML = "";
  select.appendChild(new Option(`${phone} · approved field phone`, phone));
  select.value = phone;
  button.disabled = false;
  const projectInput = document.getElementById("dailyPdfProject");
  const slugs = currentUserProjectSlugs();
  if (projectInput && slugs.length === 1 && !String(projectInput.value || "").trim()) {
    projectInput.value = slugs[0];
  }
  refreshDailyPdfProjectOptions(syntheticSmsUserForDailyPdf());
}

function refreshDailyReportTitleEditor() {
  const select = document.getElementById("reportTitleEditSelect");
  if (!select || !roleAtLeastClient(currentUserRole(), "management")) return;
  const prev = select.value;
  select.innerHTML = '<option value="">Select a report...</option>';
  const sorted = [...dailyReportsCache].sort((a, b) => {
    const aTs = a.createdAt && a.createdAt.seconds ? a.createdAt.seconds : 0;
    const bTs = b.createdAt && b.createdAt.seconds ? b.createdAt.seconds : 0;
    return bTs - aTs;
  });
  for (const report of sorted) {
    if (!currentUserCanAccessProject(report.projectId || "")) continue;
    const label = `${report.reportTitle || report.reportType || "Report"} · ${report.dateKey || ""} (${report.id})`;
    select.appendChild(new Option(label, report.id));
  }
  if ([...select.options].some((o) => o.value === prev)) {
    select.value = prev;
  }
}

function syncAssistantComposerPhoneSelect(docs) {
  const selectIds = ["assistantComposerPhone", "assistantSchedulePhone"];
  const scopedDocs = assistantComposerPhoneDocsForCurrentUser(docs);
  const restrictToApprovedPhone = !assistantComposerShowsAllSmsUsers();

  for (const selectId of selectIds) {
    const select = document.getElementById(selectId);
    if (!select) continue;
    const previous = select.value;
    select.innerHTML = "";
    if (!scopedDocs.length) {
      if (restrictToApprovedPhone) {
        const approved = String(currentAppAccess?.approvedPhoneE164 || "").trim();
        select.innerHTML = approved
          ? '<option value="">Your approved phone is not registered as an SMS user yet. Text the Twilio number once from that phone.</option>'
          : '<option value="">Add an approved field phone on your member record (Admin → Team) to use the assistant.</option>';
      } else {
        select.innerHTML = '<option value="">No users yet - text the Twilio number first</option>';
      }
      continue;
    }
    if (restrictToApprovedPhone && scopedDocs.length === 1) {
      const user = scopedDocs[0];
      const phone = user.phoneE164 || user.id;
      select.appendChild(new Option(`${phone} · ${user.activeProjectSlug || "no project"}`, phone));
      select.value = phone;
    } else {
      select.appendChild(new Option("Select phone...", ""));
      for (const user of scopedDocs) {
        const phone = user.phoneE164 || user.id;
        const option = new Option(`${phone} · ${user.activeProjectSlug || "no project"}`, phone);
        select.appendChild(option);
      }
      if (scopedDocs.some((user) => (user.phoneE164 || user.id) === previous)) {
        select.value = previous;
      }
    }
  }
  const button = document.getElementById("assistantComposerSendBtn");
  if (button && !scopedDocs.length) button.disabled = true;
  renderAssistantComposer();
}

function renderProjectManager() {
  const phoneSelect = document.getElementById("projectPhone");
  const activeSelect = document.getElementById("projectActiveSelect");
  const setButton = document.getElementById("projectSetActiveBtn");
  const saveLogoButton = document.getElementById("projectSaveLogoBtn");
  const uploadLogoButton = document.getElementById("projectUploadLogoBtn");
  const savePdfPushButton = document.getElementById("projectSavePdfPushBtn");
  const pdfPushPresetButton = document.getElementById("projectPdfPushPresetBtn");
  const logoInput = document.getElementById("projectLogoStoragePath");
  const pdfPushEnabledInput = document.getElementById("projectPdfPushEnabled");
  const pdfPushReportTypeInput = document.getElementById("projectPdfPushReportType");
  const pdfPushTimeInput = document.getElementById("projectPdfPushTime");
  const pdfPushAudienceInput = document.getElementById("projectPdfPushAudience");
  const pdfPushSummary = document.getElementById("projectPdfPushSummary");
  const createButton = document.getElementById("projectCreateBtn");
  const ownedList = document.getElementById("projectOwnedList");
  if (!phoneSelect || !activeSelect || !setButton || !createButton || !ownedList) return;

  const user = findUserByPhone(phoneSelect.value);
  createButton.disabled = !user;
  activeSelect.innerHTML = "";

  if (!user) {
    activeSelect.innerHTML = '<option value="">Select a phone first...</option>';
    activeSelect.disabled = true;
    setButton.disabled = true;
    if (saveLogoButton) saveLogoButton.disabled = true;
    if (uploadLogoButton) uploadLogoButton.disabled = true;
    if (savePdfPushButton) savePdfPushButton.disabled = true;
    if (pdfPushPresetButton) pdfPushPresetButton.disabled = true;
    if (logoInput) logoInput.value = "";
    if (pdfPushEnabledInput) pdfPushEnabledInput.value = "true";
    if (pdfPushReportTypeInput) pdfPushReportTypeInput.value = "journal";
    if (pdfPushTimeInput) pdfPushTimeInput.value = "21:00";
    if (pdfPushAudienceInput) pdfPushAudienceInput.value = "management";
    if (pdfPushSummary) {
      pdfPushSummary.textContent = "Select a project to review its nightly report push settings.";
    }
    ownedList.textContent = "Select a phone to view its projects.";
    return;
  }

  const projects = getAccessibleProjectsForUser(user);
  if (!projects.length) {
    activeSelect.innerHTML = '<option value="">No projects assigned yet</option>';
    activeSelect.disabled = true;
    setButton.disabled = true;
    if (saveLogoButton) saveLogoButton.disabled = true;
    if (uploadLogoButton) uploadLogoButton.disabled = true;
    if (savePdfPushButton) savePdfPushButton.disabled = true;
    if (pdfPushPresetButton) pdfPushPresetButton.disabled = true;
    if (logoInput) logoInput.value = "";
    if (pdfPushEnabledInput) pdfPushEnabledInput.value = "true";
    if (pdfPushReportTypeInput) pdfPushReportTypeInput.value = "journal";
    if (pdfPushTimeInput) pdfPushTimeInput.value = "21:00";
    if (pdfPushAudienceInput) pdfPushAudienceInput.value = "management";
    if (pdfPushSummary) {
      pdfPushSummary.textContent = "Select a project to review its nightly report push settings.";
    }
    ownedList.textContent = "No projects assigned yet. Create the first one below.";
    refreshDailyPdfProjectOptions(user);
    return;
  }

  for (const project of projects) {
    const slug = normalizeProjectSlugClient(project.slug || project.id);
    activeSelect.appendChild(new Option(`${project.name || slug} (${slug})`, slug));
  }

  const activeProjectSlug = normalizeProjectSlugClient(user.activeProjectSlug);
  activeSelect.value = projects.some(
    (project) => normalizeProjectSlugClient(project.slug || project.id) === activeProjectSlug
  )
    ? activeProjectSlug
    : normalizeProjectSlugClient(projects[0].slug || projects[0].id);
  activeSelect.disabled = false;
  setButton.disabled = false;
  if (saveLogoButton) saveLogoButton.disabled = false;
  if (uploadLogoButton) uploadLogoButton.disabled = false;
  if (savePdfPushButton) savePdfPushButton.disabled = false;
  if (pdfPushPresetButton) pdfPushPresetButton.disabled = false;
  const selectedProject = projects.find(
    (project) => normalizeProjectSlugClient(project.slug || project.id) === activeSelect.value
  );
  if (logoInput) {
    logoInput.value =
      selectedProject && selectedProject.reportLogoStoragePath
        ? String(selectedProject.reportLogoStoragePath)
        : "";
  }
  const pdfPushSettings = normalizeProjectPdfPushSettingsClient(selectedProject && selectedProject.pdfPushSettings);
  if (pdfPushEnabledInput) pdfPushEnabledInput.value = pdfPushSettings.enabled ? "true" : "false";
  if (pdfPushReportTypeInput) pdfPushReportTypeInput.value = pdfPushSettings.reportType;
  if (pdfPushTimeInput) pdfPushTimeInput.value = pdfPushSettings.scheduleTimeLocal;
  if (pdfPushAudienceInput) pdfPushAudienceInput.value = pdfPushSettings.audience;
  if (pdfPushSummary) {
    pdfPushSummary.textContent = describeProjectPdfPushSettingsClient(selectedProject && selectedProject.pdfPushSettings);
  }

  ownedList.innerHTML = projects
    .map((project) => {
      const slug = normalizeProjectSlugClient(project.slug || project.id);
      const activePill = slug === activeProjectSlug ? '<span class="pill pill-ai">active</span>' : "";
      const ownerLabel = project.ownerPhoneE164 ? "owned" : "legacy assignment";
      const location = project.location
        ? `<div class="project-owned-meta muted small">${esc(project.location)}</div>`
        : "";
      const logo = project.reportLogoStoragePath
        ? `<div class="project-owned-meta muted small">Logo: ${esc(project.reportLogoStoragePath)}</div>`
        : "";
      const push = normalizeProjectPdfPushSettingsClient(project.pdfPushSettings);
      const pushSummary = push.enabled
        ? `Auto PDF: ${push.reportType} at ${push.scheduleTimeLocal} to ${push.audience === "project_users" ? "project users" : "management"}`
        : "Auto PDF: disabled";
      return `
        <div class="project-owned-item${slug === activeSelect.value ? " report-row-highlight" : ""}">
          <div class="project-owned-name">${esc(project.name || slug)} ${activePill}</div>
          <div class="project-owned-meta muted small mono">${esc(slug)} · ${esc(ownerLabel)}</div>
          ${location}
          ${logo}
          <div class="project-owned-meta muted small">${esc(pushSummary)}</div>
        </div>`;
    })
    .join("");

  refreshDailyPdfProjectOptions(user);
}

function renderAppMembersList() {
  if (!appMembersEl) return;
  if (!appMembersCache.length) {
    appMembersEl.innerHTML = '<div class="row-item muted">No app members configured yet.</div>';
    return;
  }
  appMembersEl.innerHTML = appMembersCache
    .map((member) => {
      const email = String(member.email || member.id || "").trim().toLowerCase();
      const role = normalizeRoleClient(member.role);
      const projects = Array.isArray(member.projectSlugs) ? member.projectSlugs.join(", ") : "";
      const selfDeleteAttrs =
        email && email === currentUserEmail()
          ? 'disabled title="You cannot delete your own member record."'
          : "";
      return `
        <div class="row-item" data-member-email="${esc(email)}">
          <div><span class="pill pill-user">${esc(role)}</span>${member.active === false ? '<span class="pill pill-warn">inactive</span>' : ""}</div>
          <div><strong>${esc(member.displayName || member.email || member.id)}</strong></div>
          <div class="muted small mono">${esc(member.email || member.id || "")}</div>
          <div>Approved phone: ${esc(member.approvedPhoneE164 || "-")}</div>
          <div>Company: ${esc(member.company || "-")}</div>
          <div>Projects: ${esc(member.allProjects ? "all projects" : projects || "-")}</div>
          <div>Can approve notes: ${member.canApproveNotes ? "yes" : "no"}</div>
          <div class="project-manager-actions">
            <button type="button" class="btn-secondary" data-member-edit="${esc(email)}">Edit</button>
            <button type="button" class="btn-secondary btn-danger" data-member-delete="${esc(email)}" ${selfDeleteAttrs}>Delete</button>
          </div>
        </div>`;
    })
    .join("");
}

function renderProjectNotesRequestForm() {
  const reportSelect = document.getElementById("projectNotesReportSelect");
  const metaEl = document.getElementById("projectNotesReportMeta");
  const currentEl = document.getElementById("projectNotesCurrent");
  const proposedEl = document.getElementById("projectNotesProposed");
  const submitBtn = document.getElementById("projectNotesSubmitBtn");
  if (!reportSelect || !metaEl || !currentEl || !proposedEl || !submitBtn) return;

  const previous = reportSelect.value;
  const reports = dailyReportsCache.filter((report) => currentUserCanAccessProject(report.projectId || ""));
  reportSelect.innerHTML = '<option value="">Select a report...</option>';
  for (const report of reports) {
    if (!report.projectId) continue;
    const label = [
      report.projectName || report.projectId,
      report.reportType || "report",
      report.dateKey || "",
    ]
      .filter(Boolean)
      .join(" · ");
    reportSelect.appendChild(new Option(label, report.id));
  }
  if (reports.some((report) => report.id === previous)) {
    reportSelect.value = previous;
  } else if (!reportSelect.value && reports.length) {
    reportSelect.value = reports[0].id;
  }

  const report = reports.find((item) => item.id === reportSelect.value) || null;
  if (!report) {
    metaEl.textContent = "Select a report to load its project notes.";
    currentEl.value = "";
    submitBtn.disabled = true;
    return;
  }

  const project = projectsCache.find(
    (item) => normalizeProjectSlugClient(item.slug || item.id) === normalizeProjectSlugClient(report.projectId || "")
  );
  currentEl.value = project && project.notes ? String(project.notes) : "";
  metaEl.innerHTML = `
    <div><strong>Project:</strong> ${esc(report.projectName || report.projectId || "-")}</div>
    <div><strong>Report:</strong> ${esc(report.reportTitle || report.reportType || report.id)}</div>
    <div><strong>Date:</strong> ${esc(report.dateKey || report.dateRangeStartKey || "-")}</div>
  `;
  submitBtn.disabled = normalizeRoleClient(currentUserRole()) === "viewer";
}

function renderProjectNoteRequests() {
  if (!projectNoteEditRequestsEl) return;
  if (!projectNoteRequestsCache.length) {
    projectNoteEditRequestsEl.innerHTML = '<div class="row-item muted">No note edit requests yet.</div>';
    return;
  }
  projectNoteEditRequestsEl.innerHTML = projectNoteRequestsCache
    .map((item) => {
      const statusClass =
        item.status === "approved" ? "pill-ai" : item.status === "rejected" ? "pill-warn" : "pill-issue";
      const actions =
        currentUserCanApproveNotes() && item.status === "pending"
          ? `<div class="project-manager-actions">
              <button type="button" class="btn-primary" data-approve-request="${esc(item.id)}">Approve</button>
              <button type="button" class="btn-secondary" data-reject-request="${esc(item.id)}">Reject</button>
            </div>`
          : "";
      return `
        <div class="row-item">
          <div><span class="pill ${statusClass}">${esc(item.status || "pending")}</span></div>
          <div><strong>${esc(item.projectName || item.projectSlug || "-")}</strong></div>
          <div class="muted small">Requested by ${esc(item.requestedByName || item.requestedByEmail || "-")} · ${fmtTime(item.createdAt)}</div>
          <div class="muted small">Report: ${esc(item.reportTitle || item.reportId || "-")} · ${esc(item.reportDateKey || "-")}</div>
          <div><strong>Current notes</strong></div>
          <div class="muted small">${esc(String(item.currentNotes || "-").slice(0, 400))}</div>
          <div><strong>Proposed notes</strong></div>
          <div>${esc(String(item.proposedNotes || "").slice(0, 700))}</div>
          ${item.requesterComment ? `<div class="muted small">Requester comment: ${esc(item.requesterComment)}</div>` : ""}
          ${item.reviewerComment ? `<div class="muted small">Reviewer comment: ${esc(item.reviewerComment)}</div>` : ""}
          ${actions}
        </div>`;
    })
    .join("");
}

function syncLabourReportLabourerOptions() {
  const select = document.getElementById("labourReportLabourerPhone");
  if (!select) return;
  const previous = select.value;
  select.innerHTML = '<option value="">All labourers</option>';
  const sorted = [...labourersCache].sort((a, b) =>
    labourerLabelClient(a).localeCompare(labourerLabelClient(b))
  );
  for (const labourer of sorted) {
    const phone = String(labourer.phoneE164 || labourer.id || "").trim();
    if (!phone) continue;
    const label = labourerLabelClient(labourer) || phone;
    const option = new Option(`${label} · ${phone}${labourer.active === false ? " (inactive)" : ""}`, phone);
    select.appendChild(option);
  }
  if ([...select.options].some((option) => option.value === previous)) {
    select.value = previous;
  }
}

function syncLabourReportProjectOptions() {
  const list = document.getElementById("labourReportProjectOptions");
  if (!list) return;
  const input = document.getElementById("labourReportProject");
  const previous = input ? String(input.value || "").trim() : "";
  list.innerHTML = "";
  const projects = [...projectsCache]
    .map((project) => normalizeProjectSlugClient(project.slug || project.id))
    .filter(Boolean)
    .sort((a, b) => a.localeCompare(b));
  for (const slug of projects) {
    const option = document.createElement("option");
    option.value = slug;
    list.appendChild(option);
  }
  if (input && previous) input.value = previous;
}

function renderLabourSummary() {
  if (labourersCountEl) labourersCountEl.textContent = String(labourersCache.length || 0);
  const workedT = sumHoursClient(labourTodayCache);
  if (labourTodayHoursEl) labourTodayHoursEl.textContent = `${formatHoursClient(workedT)} hours`;
  if (labourTodayEntriesEl) {
    const nT = labourTodayCache.length || 0;
    labourTodayEntriesEl.textContent = `${nT} entries`;
  }
  const workedW = sumHoursClient(labourWeekCache);
  if (labourWeekHoursEl) labourWeekHoursEl.textContent = `${formatHoursClient(workedW)} hours`;
  if (labourWeekEntriesEl) {
    const nW = labourWeekCache.length || 0;
    labourWeekEntriesEl.textContent = `${nW} entries`;
  }
  const workedP = sumHoursClient(labourPayCache);
  if (labourPayHoursEl) labourPayHoursEl.textContent = `${formatHoursClient(workedP)} hours`;
  if (labourPayEntriesEl) {
    const nP = labourPayCache.length || 0;
    labourPayEntriesEl.textContent = `${nP} entries`;
  }
}

function renderLabourersList() {
  if (!labourersEl) return;
  if (!labourersCache.length) {
    labourersEl.innerHTML = '<div class="row-item muted">No labourers registered yet.</div>';
    return;
  }
  labourersEl.innerHTML = labourersCache
    .map((item) => {
      const phone = String(item.phoneE164 || item.id || "").trim();
      const projects = Array.isArray(item.projectSlugs) ? item.projectSlugs.join(", ") : "";
      const activePill = item.active === false ? '<span class="pill pill-warn">inactive</span>' : '<span class="pill pill-ai">active</span>';
      return `
        <div class="row-item" data-labourer-phone="${esc(phone)}">
          <div>${activePill}</div>
          <div><strong>${esc(labourerLabelClient(item) || phone || "-")}</strong></div>
          <div class="muted small mono">${esc(phone || "-")}</div>
          <div>Projects: ${esc(projects || "-")}</div>
          <div class="muted small">Site Logistics: ${esc(Array.isArray(item.siteLogisticsIds) && item.siteLogisticsIds.length ? item.siteLogisticsIds.join(", ") : "not linked")}</div>
          <div class="muted small">Updated: ${fmtTime(item.updatedAt)}</div>
          <div class="project-manager-actions">
            <button type="button" class="btn-secondary" data-labourer-edit="${esc(phone)}">Edit</button>
            <button type="button" class="btn-secondary btn-danger" data-labourer-delete="${esc(phone)}">Delete</button>
          </div>
        </div>`;
    })
    .join("");
}

function renderLabourEntriesList() {
  if (!labourEntriesEl) return;
  if (!labourEntriesCache.length) {
    labourEntriesEl.innerHTML = '<div class="row-item muted">No labour entries yet. Text hours to the Twilio number or save one here.</div>';
    return;
  }
  labourEntriesEl.innerHTML = labourEntriesCache
    .slice()
    .sort((a, b) => {
      const aTs = a.createdAt && a.createdAt.seconds ? a.createdAt.seconds : 0;
      const bTs = b.createdAt && b.createdAt.seconds ? b.createdAt.seconds : 0;
      return bTs - aTs;
    })
    .map((entry) => {
      const title = labourerLabelClient(entry) || entry.labourerPhone || "Unknown";
      const project = entry.projectSlug ? `Project: ${entry.projectSlug}` : "Project: -";
      const notes = entry.notes ? `<div class="muted small">Notes: ${esc(String(entry.notes).slice(0, 220))}</div>` : "";
      const h = labourHoursFromEntryClient(entry);
      const hourPill = `${esc(formatHoursClient(h))}h`;
      return `
        <div class="row-item" data-labour-entry-id="${esc(entry.id)}">
          <div><span class="pill pill-issue">${hourPill}</span><span class="pill pill-ai">${esc(entry.reportDateKey || "-")}</span></div>
          <div><strong>${esc(title)}</strong> · ${project}</div>
          <div class="muted small">${esc(String(entry.workOn || "").slice(0, 260))}</div>
          ${labourLinesSummary(entry) ? `<div class="small">${esc(labourLinesSummary(entry))}</div>` : ""}
          ${labourHoursCorrectionText(entry) ? `<div class="small labour-review-corrected">${esc(labourHoursCorrectionText(entry))}</div>` : ""}
          ${notes}
          <div class="muted small mono">${fmtTime(entry.createdAt)} · ${esc(entry.source || "dashboard")} · ${esc(entry.labourerPhone || "")}</div>
        </div>`;
    })
    .join("");
}

/** Reports page: the Winter Heat workbook first, then labourer Daily Summaries, newest work day first. */
function renderLabourBillingReports(docs) {
  const workbooks = docs.filter((d) => d.type === "winterHeatWorkbook");
  const daily = docs.filter((d) => d.type === "labourDailySummary")
    .sort((a, b) => String(b.dateKey || "").localeCompare(String(a.dateKey || "")) || String(a.labourerName || "").localeCompare(String(b.labourerName || "")));
  const open = (d, label) => `<a href="#" data-report-collection="labourBillingReports" data-report-id="${esc(d.id)}" onclick="return window.gridlineOpenProtectedReport(this)">${label}</a>`;
  const rows = [
    ...workbooks.map((d) => `
      <div class="row-item">
        <div><strong>Winter Heat workbook</strong> · ${esc(d.projectSlug || "all projects")}</div>
        <div class="muted small">From ${esc(d.seasonStartKey || "")} · ${esc(formatHoursClient(d.winterHeatHours))}h Winter Heat over ${esc(String(d.days || 0))} days · ${esc(String(d.pendingEntries || 0))} entries waiting for review · updated ${fmtTime(d.updatedAt)}</div>
        <div>${open(d, "Open Excel")}</div>
      </div>`),
    ...daily.map((d) => `
      <div class="row-item">
        <div><span class="pill pill-ai">${esc(d.dateKey || "-")}</span> <strong>${esc(d.labourerName || "-")}</strong> · ${esc(d.projectSlug || "-")}</div>
        <div class="muted small">${esc(formatHoursClient(d.totalHours))}h total · Winter Heat ${esc(formatHoursClient(d.winterHeatHours))}h${d.supervisor || d.approvedByEmail ? ` · approved by ${esc(d.supervisor && !String(d.supervisor).includes("@") ? d.supervisor : d.approvedByEmail || d.supervisor)}` : ""}</div>
        <div>${open(d, "Open PDF")}</div>
      </div>`),
  ];
  return rows.length ? rows.join("") : '<div class="row-item muted">None yet. Approve a labourer\'s day in Labour → Review hours by activity.</div>';
}

function renderLabourReportsList() {
  if (!labourReportsEl) return;
  if (!labourReportsCache.length) {
    labourReportsEl.innerHTML = '<div class="row-item muted">No labour reports generated yet.</div>';
    return;
  }
  labourReportsEl.innerHTML = labourReportsCache
    .slice()
    .sort((a, b) => {
      const aTs = a.createdAt && a.createdAt.seconds ? a.createdAt.seconds : 0;
      const bTs = b.createdAt && b.createdAt.seconds ? b.createdAt.seconds : 0;
      return bTs - aTs;
    })
    .map((report) => {
      const scopeBits = [
        report.reportTitle || "Labour Hours Report",
        report.labourerName || report.labourerPhone || "All labourers",
        report.projectSlug || "All projects",
        report.startKey && report.endKey ? `${report.startKey} to ${report.endKey}` : report.startKey || report.endKey || "",
      ].filter(Boolean);
      const link = report.id
        ? `<a href="#" data-report-collection="labourReports" data-report-id="${esc(report.id)}" onclick="return window.gridlineOpenProtectedReport(this)">Open PDF</a>`
        : "";
      return `
        <div class="row-item">
          <div class="mono">${fmtTime(report.createdAt)}</div>
          <div><strong>${esc(report.reportTitle || "Labour Hours Report")}</strong></div>
          <div class="muted small">${esc(scopeBits.slice(1).join(" · "))}</div>
          <div class="muted small">${esc(formatHoursClient(report.totalHours))} hours · ${esc(String(report.totalEntries || 0))} entries</div>
          <div>${link}</div>
        </div>`;
    })
    .join("");
  scheduleHydrateMediaThumbs();
}

function renderLabourPanel() {
  syncLabourReportLabourerOptions();
  syncLabourReportProjectOptions();
  renderLabourSummary();
  renderLabourersList();
  renderLabourEntriesList();
  renderLabourReportsList();
  renderLabourReview(document.getElementById("labourReview"), labourEntriesCache, { labourerLabel: (e) => labourerLabelClient(e) || e.labourerPhone || "Unknown" });
}

function syncLabourReportDateDefaults() {
  const startInput = document.getElementById("labourReportStart");
  const endInput = document.getElementById("labourReportEnd");
  if (!startInput || !endInput) return;
  const today = todayDateKeyEastern();
  if (!String(startInput.value || "").trim()) startInput.value = startOfWeekDateKeyClient(today);
  if (!String(endInput.value || "").trim()) endInput.value = today;
}

function setLabourReportRange(mode) {
  const startInput = document.getElementById("labourReportStart");
  const endInput = document.getElementById("labourReportEnd");
  if (!startInput || !endInput) return;
  const today = todayDateKeyEastern();
  if (mode === "today") {
    startInput.value = today;
    endInput.value = today;
  } else if (mode === "week") {
    startInput.value = startOfWeekDateKeyClient(today);
    endInput.value = today;
  } else if (mode === "month") {
    startInput.value = startOfMonthDateKeyClient(today);
    endInput.value = today;
  } else if (mode === "pay") {
    startInput.value = biweeklyPayPeriodStartKeyClient(today) || today;
    endInput.value = today;
  }
}

function loadLabourerIntoForm(phone) {
  const target = String(phone || "").trim();
  if (!target) return;
  const item = labourersCache.find((row) => String(row.phoneE164 || row.id || "").trim() === target);
  if (!item) return;
  const phoneInput = document.getElementById("labourerPhone");
  const nameInput = document.getElementById("labourerName");
  const projectsInput = document.getElementById("labourerProjects");
  const activeInput = document.getElementById("labourerActive");
  const result = document.getElementById("labourerManagerResult");
  if (phoneInput) phoneInput.value = target;
  if (nameInput) nameInput.value = String(item.displayName || item.name || "").trim();
  if (projectsInput) projectsInput.value = Array.isArray(item.projectSlugs) ? item.projectSlugs.join(", ") : "";
  const siteLogisticsInput = document.getElementById("labourerSiteLogistics");
  if (siteLogisticsInput) siteLogisticsInput.value = Array.isArray(item.siteLogisticsIds) ? item.siteLogisticsIds.join(", ") : "";
  if (activeInput) activeInput.checked = item.active !== false;
  if (result) {
    result.textContent = `Editing ${item.displayName || item.name || target}`;
    result.className = "project-manager-result muted small";
  }
}

function clearLabourerForm() {
  const phoneInput = document.getElementById("labourerPhone");
  const nameInput = document.getElementById("labourerName");
  const projectsInput = document.getElementById("labourerProjects");
  const activeInput = document.getElementById("labourerActive");
  if (phoneInput) phoneInput.value = "";
  if (nameInput) nameInput.value = "";
  if (projectsInput) projectsInput.value = "";
  const siteLogisticsInput = document.getElementById("labourerSiteLogistics");
  if (siteLogisticsInput) siteLogisticsInput.value = "";
  if (activeInput) activeInput.checked = true;
}

function renderAssistantComposer() {
  const phoneSelect = document.getElementById("assistantComposerPhone");
  const details = document.getElementById("assistantComposerProject");
  const sendButton = document.getElementById("assistantComposerSendBtn");
  const bodyInput = document.getElementById("assistantComposerBody");
  const photoInput = document.getElementById("assistantComposerPhotos");
  const audioInput = document.getElementById("assistantComposerAudio");
  const transcribeButton = document.getElementById("assistantComposerTranscribeBtn");
  const schedulePhoneSelect = document.getElementById("assistantSchedulePhone");
  const scheduleDetails = document.getElementById("assistantScheduleProjectDetails");
  const scheduleFileInput = document.getElementById("assistantScheduleFile");
  const scheduleParseButton = document.getElementById("assistantScheduleParseBtn");
  const scheduleCreateReportButton = document.getElementById("assistantScheduleCreateReportBtn");
  const scheduleCreateCloseoutButton = document.getElementById("assistantScheduleCreateCloseoutBtn");
  const scheduleProjectInput = document.getElementById("assistantScheduleProject");
  if (!phoneSelect || !details || !sendButton || !bodyInput) return;

  const user = resolveSmsUserForAssistant(phoneSelect.value);
  const hasBody = String(bodyInput.value || "").trim() !== "";
  const photoCount = photoInput && photoInput.files ? photoInput.files.length : 0;
  const audioCount = audioInput && audioInput.files ? audioInput.files.length : 0;
  const scheduleFileCount = scheduleFileInput && scheduleFileInput.files ? scheduleFileInput.files.length : 0;
  const scheduleUser = resolveSmsUserForAssistant(schedulePhoneSelect ? schedulePhoneSelect.value : "");
  // Keep action button clickable so validation messages can explain what is missing.
  sendButton.disabled = false;
  if (transcribeButton) transcribeButton.disabled = !user || !audioCount;
  if (scheduleParseButton) scheduleParseButton.disabled = !scheduleFileCount;
  // Keep report button clickable; handler validates requirements and prints explicit messages.
  if (scheduleCreateReportButton) scheduleCreateReportButton.disabled = false;
  if (scheduleCreateCloseoutButton) scheduleCreateCloseoutButton.disabled = false;

  const projectSelect = document.getElementById("assistantComposerProjectSelect");
  if (projectSelect && document.activeElement !== projectSelect) {
    // The phone's projects, with its active one selected. Switching it changes the phone's active project
    // (the same as texting it), which is admin-only on the server.
    const projects = user ? getAccessibleProjectsForUser(user) : [];
    const active = user ? normalizeProjectSlugClient(user.activeProjectSlug) : "";
    projectSelect.innerHTML = "";
    if (!user) projectSelect.appendChild(new Option("Select a phone first...", ""));
    else if (!projects.length) projectSelect.appendChild(new Option("No projects assigned to this phone", ""));
    else {
      if (!projects.some((project) => normalizeProjectSlugClient(project.slug || project.id) === active)) {
        projectSelect.appendChild(new Option("No active project - choose one", ""));
      }
      for (const project of projects) {
        const slug = normalizeProjectSlugClient(project.slug || project.id);
        projectSelect.appendChild(new Option(`${project.name || slug} (${slug})`, slug));
      }
      projectSelect.value = active;
    }
    const canSwitch = roleAtLeastClient(currentUserRole(), "admin");
    projectSelect.disabled = !user || !projects.length || !canSwitch;
    projectSelect.title = canSwitch ? "Switch this phone's active project" : "Only admins can switch the active project here; text the assistant to switch it.";
  }

  if (!user) {
    details.textContent = "Select a phone to use its active project context.";
  } else {
    const projects = getAccessibleProjectsForUser(user);
    details.innerHTML = `
      <div><strong>Active project:</strong> ${esc(user.activeProjectSlug || "none")}</div>
      <div><strong>Project count:</strong> ${esc(String(projects.length || 0))}</div>
      <div><strong>Photos queued:</strong> ${esc(String(photoCount))}</div>
      <div><strong>Voice notes queued:</strong> ${esc(String(audioCount))}</div>
      <div><strong>Message ready:</strong> ${hasBody ? "yes" : "no"}</div>
      <div class="muted small">Backdated example: log note (2026-04-16) Dewatering complete on east side</div>
    `;
  }

  if (!scheduleDetails) return;

  if (!scheduleUser) {
    scheduleDetails.textContent =
      "Select a phone to use its active project context for lookahead parsing and report generation.";
    return;
  }

  const scheduleProjects = getAccessibleProjectsForUser(scheduleUser);
  const activeProject = getActiveProjectRecordForUser(scheduleUser);
  if (scheduleProjectInput && !String(scheduleProjectInput.value || "").trim() && activeProject) {
    scheduleProjectInput.value = activeProject.name || activeProject.slug || activeProject.id || "";
  }
  scheduleDetails.innerHTML = `
    <div><strong>Active project:</strong> ${esc(scheduleUser.activeProjectSlug || "none")}</div>
    <div><strong>Project count:</strong> ${esc(String(scheduleProjects.length || 0))}</div>
    <div><strong>Schedules queued:</strong> ${esc(String(scheduleFileCount))}</div>
    <div class="muted small">Use this page for parse, activities PDF, and closeout PDF generation.</div>
  `;
}

function timestampSeconds(value) {
  return value && value.seconds ? value.seconds : 0;
}

function sortByCreatedAtDesc(docs) {
  return [...(docs || [])].sort((a, b) => timestampSeconds(b.createdAt) - timestampSeconds(a.createdAt));
}

function parseCommTimestampMs(item) {
  const eventAtMs = Number(item?.eventAtMs);
  if (Number.isFinite(eventAtMs)) return eventAtMs;
  const createdAtSeconds = timestampSeconds(item?.createdAt);
  if (createdAtSeconds > 0) return createdAtSeconds * 1000;
  if (item?.eventAtIso) {
    const parsed = Date.parse(String(item.eventAtIso));
    if (Number.isFinite(parsed)) return parsed;
  }
  if (item?.createdAt && typeof item.createdAt === "string") {
    const parsed = Date.parse(item.createdAt);
    if (Number.isFinite(parsed)) return parsed;
  }
  return 0;
}

function sortByCommTimestampDesc(items) {
  return [...(Array.isArray(items) ? items : [])].sort((a, b) => {
    const aItem = a && typeof a === "object" && "item" in a ? a.item : a;
    const bItem = b && typeof b === "object" && "item" in b ? b.item : b;
    return parseCommTimestampMs(bItem) - parseCommTimestampMs(aItem);
  });
}

function communicationChannelLabel(value) {
  const raw = String(value || "").trim().toLowerCase();
  if (!raw) return "sms";
  if (raw === "voice") return "voice";
  if (raw === "webhook") return "webhook";
  return raw;
}

function isVoiceMessage(msg) {
  return String(msg?.channel || "").trim().toLowerCase() === "voice";
}

function isTextMessage(msg) {
  return !isVoiceMessage(msg);
}

function messageMediaCount(msg) {
  if (Number.isFinite(msg?.mediaAttachedCount) && msg.mediaAttachedCount > 0) return msg.mediaAttachedCount;
  if (Number.isFinite(msg?.numMedia) && msg.numMedia > 0) return msg.numMedia;
  return Array.isArray(msg?.mediaIds) ? msg.mediaIds.length : 0;
}

function renderMessageRow(msg, options = {}) {
  const {
    mediaLabel = "MMS",
    showPhotoStrip = false,
    showVoiceMeta = false,
    mediaDocs = [],
    showChannel = false,
  } = options;
  const dir = msg.direction === "inbound" ? "inbound" : "outbound";
  const pillClass = dir === "inbound" ? "pill-inbound" : "pill-outbound";
  const channelRaw = communicationChannelLabel(msg?.channel);
  const channelClass = channelRaw === "voice" ? "pill-ai" : channelRaw === "webhook" ? "pill-user" : "pill-user";
  const channelPill = showChannel ? ` <span class="pill ${channelClass}">${esc(`channel:${channelRaw}`)}</span>` : "";
  const aiPill =
    msg.aiError || (msg.command === "ai_error" && msg.aiError)
      ? '<span class="pill pill-warn">AI error</span>'
      : msg.aiUsed
        ? '<span class="pill pill-ai">AI</span>'
        : msg.command
          ? `<span class="pill pill-ai">${esc(msg.command)}</span>`
          : "";
  const proj = msg.projectSlug ? `<div><strong>Project:</strong> ${esc(msg.projectSlug)}</div>` : "";
  const err =
    msg.aiError && dir === "outbound" ? `<div class="muted small">Error: ${esc(msg.aiError)}</div>` : "";
  const mediaCount = messageMediaCount(msg);
  const mediaPill = mediaCount ? `<span class="pill pill-ai">${esc(mediaLabel)} ${esc(String(mediaCount))}</span>` : "";
  const photoUrls = Array.isArray(msg.photoPreviewUrls) ? msg.photoPreviewUrls.filter(Boolean) : [];
  const photoPaths = Array.isArray(msg.photoStoragePaths) ? msg.photoStoragePaths.filter(Boolean) : [];
  const photoStrip =
    showPhotoStrip && photoPaths.length
        ? `<div class="message-photo-strip">${photoPaths
            .map(
              (storagePath) =>
                `<a href="#" class="media-thumb-link" rel="noopener" onclick="return false" title="Loading..."><img class="media-thumb media-thumb-pending" data-storage-path="${esc(storagePath)}" src="${TRANSPARENT_PIXEL}" alt="" loading="lazy" /></a>`
            )
            .join("")}</div>`
        : showPhotoStrip && photoUrls.length
      ? `<div class="message-photo-strip">${photoUrls
          .map(
            (url) =>
              `<a href="${esc(url)}" target="_blank" rel="noopener" title="Full size"><img class="media-thumb" src="${esc(url)}" alt="" loading="lazy" referrerpolicy="no-referrer" /></a>`
          )
          .join("")}</div>`
        : "";
  const transcript = String(msg?.audioTranscription?.transcript || "").trim();
  const duration = String(msg?.recordingDuration || "").trim();
  const recordingLinks = showVoiceMeta
    ? mediaDocs
        .map((media) => {
          const directUrl = media?.downloadURL ? String(media.downloadURL).trim() : "";
          const storagePath = media?.storagePath ? String(media.storagePath).trim() : "";
          if (storagePath) {
            return `<a href="#" class="storage-link-pending" data-storage-path="${esc(storagePath)}" data-ready-label="Open recording" target="_blank" rel="noopener" onclick="return false">Resolving recording...</a>`;
          }
          if (directUrl) {
            return `<a href="${esc(directUrl)}" target="_blank" rel="noopener">Open recording</a>`;
          }
          return `<span class="muted small">Recording saved without a file link yet.</span>`;
        })
        .join(" · ")
    : "";
  const voiceMeta = showVoiceMeta
    ? `
      <div class="muted small">
        ${duration ? `Duration: ${esc(duration)}s` : "Duration: -"}
        ${transcript ? ` · Transcript saved` : ""}
        ${recordingLinks ? ` · ${recordingLinks}` : ""}
      </div>
      ${transcript ? `<div><strong>Transcript:</strong> ${esc(transcript)}</div>` : ""}`
    : "";
  return `
    <div class="row-item">
      <div><span class="pill ${pillClass}">${esc(dir)}</span>${channelPill}${mediaPill}${aiPill}</div>
      <div class="mono">${fmtTime(msg.createdAt)}</div>
      <div><strong>From:</strong> ${esc(msg.from)} -> <strong>To:</strong> ${esc(msg.to)}</div>
      ${proj}
      <div>${esc(msg.body || "")}</div>
      ${voiceMeta}
      ${photoStrip}
      ${err}
      <div class="muted small mono">sid ${esc(msg.messageSid || "")} · doc ${esc(msg.id)}</div>
    </div>`;
}

function renderShortcutEventRow(event) {
  const status = String(event?.status || "unknown").trim().toLowerCase() || "unknown";
  const statusPillClass =
    status === "recorded"
      ? "pill-ai"
      : status === "processing"
        ? "pill-user"
        : "pill-warn";
  const shortcutTime = event?.eventAtIso || event?.createdAt;
  const location = String(event?.locationLabel || "").trim();
  const notes = String(event?.notes || "").trim();
  const command = String(event?.assistantCommand || "").trim();
  const idempotencyKey = String(event?.idempotencyKey || "").trim();
  const hasLocation = Boolean(location);
  const hasCoords =
    Number.isFinite(event?.latitude) &&
    Number.isFinite(event?.longitude);
  const coords = hasCoords ? `${String(event.latitude)}, ${String(event.longitude)}` : "";
  const shortcutTimeZone = String(event?.timezone || "").trim();
  return `
    <div class="row-item">
      <div>
        <span class="pill ${statusPillClass}">${esc(status)}</span>
        ${event?.duplicate ? '<span class="pill pill-user">duplicate</span>' : ""}
        <span class="pill pill-ai">webhook</span>
      </div>
      <div class="mono">${fmtTime(shortcutTime, { timeZone: shortcutTimeZone || undefined })}</div>
      <div><strong>Event:</strong> ${esc(String(event?.eventType || "unknown"))}</div>
      <div><strong>Project:</strong> ${esc(String(event?.projectSlug || "-"))}</div>
      <div><strong>Member:</strong> ${esc(String(event?.memberEmail || "-"))} · <strong>Phone:</strong> ${esc(String(event?.phoneE164 || "-"))}</div>
      <div class="muted small">
        Report date: ${esc(String(event?.reportDateKey || "-"))} · Source: ${esc(String(event?.source || "ios_shortcuts"))}
      </div>
      ${hasLocation ? `<div><strong>Location:</strong> ${esc(location)}</div>` : ""}
      ${coords ? `<div><strong>Coordinates:</strong> ${esc(coords)}</div>` : ""}
      ${event?.timezone ? `<div><strong>Timezone:</strong> ${esc(String(event.timezone))}</div>` : ""}
      ${event?.deviceName ? `<div><strong>Device:</strong> ${esc(String(event.deviceName))}</div>` : ""}
      ${idempotencyKey ? `<div><strong>Idempotency:</strong> <span class="mono">${esc(idempotencyKey)}</span></div>` : ""}
      ${command ? `<div><strong>Assistant command:</strong> ${esc(command)}</div>` : ""}
      ${notes ? `<div><strong>Notes:</strong> ${esc(notes.slice(0, 180))}</div>` : ""}
      <div class="muted small mono">
        event ${esc(String(event?.id || ""))} · log entry ${esc(String(event?.logEntryId || "none"))} · inbound ${esc(String(event?.inboundMessageId || "none"))} · outbound ${esc(String(event?.outboundMessageId || "none"))}
      </div>
      ${event?.aiError ? `<div class="muted small">AI error: ${esc(String(event.aiError))}</div>` : ""}
    </div>`;
}

function renderShortcutEvents() {
  if (!shortcutEventsEl) return;
  const docs = sortByCreatedAtDesc(shortcutEventsCache);
  if (!docs.length) {
    shortcutEventsEl.innerHTML =
      '<div class="row-item muted small">No shortcut webhook events yet. Check the iOS Shortcuts Integration section for the latest token and URL.</div>';
    return;
  }
  shortcutEventsEl.innerHTML = docs.map(renderShortcutEventRow).join("");
}

function renderCommunicationFeed() {
  if (!communicationFeedEl) return;

  const mediaByMessageId = new Map();
  for (const media of mediaCache) {
    const sourceMessageId = String(media?.sourceMessageId || "").trim();
    if (!sourceMessageId) continue;
    if (!mediaByMessageId.has(sourceMessageId)) mediaByMessageId.set(sourceMessageId, []);
    mediaByMessageId.get(sourceMessageId).push(media);
  }

  const combined = [];
  for (const item of Array.isArray(messagesCache) ? messagesCache : []) {
    combined.push({ kind: "message", item });
  }
  for (const item of Array.isArray(shortcutEventsCache) ? shortcutEventsCache : []) {
    combined.push({ kind: "shortcut", item });
  }

  const docs = sortByCommTimestampDesc(combined);
  if (!docs.length) {
    communicationFeedEl.innerHTML =
      '<div class="row-item muted small">No communication yet. Start SMS, voice, or iOS Shortcuts activity.</div>';
    return;
  }

  communicationFeedEl.innerHTML = docs
    .map((entry) => {
      if (entry.kind === "shortcut") {
        return renderShortcutEventRow(entry.item);
      }

      const message = entry.item;
      const isVoice = isVoiceMessage(message);
      return renderMessageRow(message, {
        mediaLabel: isVoice ? "REC" : "MMS",
        showPhotoStrip: true,
        showVoiceMeta: isVoice,
        mediaDocs: mediaByMessageId.get(String(message?.id || "").trim()) || [],
        showChannel: true,
      });
    })
    .join("");

  scheduleHydrateMediaThumbs();
}

function renderVoiceMessages() {
  if (!voiceMessagesEl) return;
  const docs = sortByCreatedAtDesc(voiceMessagesCache);
  if (!docs.length) {
    voiceMessagesEl.innerHTML =
      '<div class="row-item muted small">No voice messages yet. Call the Twilio number and press 1 to leave a recording.</div>';
    return;
  }
  const mediaByMessageId = new Map();
  for (const media of mediaCache) {
    const sourceMessageId = String(media?.sourceMessageId || "").trim();
    if (!sourceMessageId) continue;
    if (!mediaByMessageId.has(sourceMessageId)) mediaByMessageId.set(sourceMessageId, []);
    mediaByMessageId.get(sourceMessageId).push(media);
  }
  voiceMessagesEl.innerHTML = docs
    .map((msg) =>
      renderMessageRow(msg, {
        mediaLabel: "REC",
        showVoiceMeta: true,
        mediaDocs: mediaByMessageId.get(String(msg.id || "").trim()) || [],
      })
    )
    .join("");
  scheduleHydrateMediaThumbs();
}

function isVoiceRecordingMedia(media) {
  const source = String(media?.source || "").trim().toLowerCase();
  const contentType = String(media?.contentType || "").trim().toLowerCase();
  return source === "voice" || contentType.startsWith("audio/");
}

function renderVoiceRecordings() {
  if (!voiceRecordingsEl) return;
  const docs = sortByCreatedAtDesc(mediaCache.filter(isVoiceRecordingMedia));
  if (!docs.length) {
    voiceRecordingsEl.innerHTML =
      '<div class="row-item muted small">No saved recordings yet. Voice recordings will appear here after callers leave a message.</div>';
    return;
  }
  voiceRecordingsEl.innerHTML = docs
    .map((media) => {
      const directUrl = media.downloadURL && String(media.downloadURL).trim();
      const storagePath = media.storagePath && String(media.storagePath).trim();
      const link = storagePath
        ? `<a href="#" class="storage-link-pending" data-storage-path="${esc(storagePath)}" data-ready-label="Open recording" target="_blank" rel="noopener" onclick="return false">Resolving recording...</a>`
        : directUrl
          ? `<a href="${esc(directUrl)}" target="_blank" rel="noopener">Open recording</a>`
          : '<span class="muted small">No file link available yet.</span>';
      return `
        <div class="row-item">
          <div><span class="pill pill-ai">recording</span></div>
          <div class="mono">${fmtTime(media.createdAt)}</div>
          <div><strong>Project:</strong> ${esc(media.projectId || media.projectSlug || "_unassigned")}</div>
          <div><strong>From:</strong> ${esc(media.senderPhone || "-")}</div>
          <div><strong>Type:</strong> ${esc(media.contentType || "audio")}</div>
          <div>${link}</div>
          <div class="muted small">${esc(media.captionText || "(no transcript excerpt saved on media record)")}</div>
          <div class="muted small mono">msg ${esc(media.sourceMessageId || "-")} · media ${esc(media.id || "-")}</div>
        </div>`;
    })
    .join("");
  scheduleHydrateMediaThumbs();
}

function clearAdminPanels() {
  const placeholder = '<div class="row-item muted small">Sign in to load this section.</div>';
  if (messagesEl) messagesEl.innerHTML = placeholder;
  if (voiceMessagesEl) voiceMessagesEl.innerHTML = placeholder;
  if (voiceRecordingsEl) voiceRecordingsEl.innerHTML = placeholder;
  if (communicationFeedEl) communicationFeedEl.innerHTML = placeholder;
  if (shortcutEventsEl) shortcutEventsEl.innerHTML = placeholder;
  if (usersEl) usersEl.innerHTML = placeholder;
  if (appMembersEl) appMembersEl.innerHTML = placeholder;
  if (labourersEl) labourersEl.innerHTML = placeholder;
  if (labourEntriesEl) labourEntriesEl.innerHTML = placeholder;
  if (labourReportsEl) labourReportsEl.innerHTML = placeholder;
  if (issuesEl) issuesEl.innerHTML = placeholder;
  if (summariesEl) summariesEl.innerHTML = placeholder;
  if (dailyReportsEl) dailyReportsEl.innerHTML = placeholder;
  if (logEntriesEl) logEntriesEl.innerHTML = placeholder;
  if (mediaEl) mediaEl.innerHTML = placeholder;
  if (projectNoteEditRequestsEl) projectNoteEditRequestsEl.innerHTML = placeholder;
}

function resetAdminCaches() {
  briefingsCache = [];
  renderBriefings();
  messagesCache = [];
  voiceMessagesCache = [];
  shortcutEventsCache = [];
  smsUsersCache = [];
  projectsCache = [];
  appMembersCache = [];
  issueLogsCache = [];
  summariesCache = [];
  dailyReportsCache = [];
  mediaCache = [];
  logEntriesCache = [];
  projectNoteRequestsCache = [];
  labourersCache = [];
  labourEntriesCache = [];
  labourReportsCache = [];
  labourTodayCache = [];
  labourWeekCache = [];
  labourPayCache = [];
  renderShortcutEvents();
  renderCommunicationFeed();
  currentAppAccess = null;
  renderDashboard();
  renderVoiceMessages();
  renderVoiceRecordings();
  renderLabourPanel();
}

function nonEmptyStringErr(value) {
  return typeof value === "string" && value.trim() !== "";
}

function mediaLooksLikeImage(media, contentTypeLower) {
  if (contentTypeLower.startsWith("image/")) return true;
  const storagePath = String(media.storagePath || "").toLowerCase();
  return /\.(jpe?g|png|gif|webp|heic|bmp)(\?.*)?$/i.test(storagePath);
}

function mediaThumbOrFallback(media) {
  const contentType = String(media.contentType || "").trim().toLowerCase();
  const blocked = nonEmptyStringErr(media.downloadError) || nonEmptyStringErr(media.uploadError);
  const directUrl = media.downloadURL && !blocked ? String(media.downloadURL).trim() : "";
  const storagePath = media.storagePath && !blocked ? String(media.storagePath).trim() : "";
  const asImage = mediaLooksLikeImage(media, contentType);
  const mediaId = String(media.id || "");

  if (storagePath && asImage) {
    return `<div class="media-thumb-cell"><a href="#" class="media-thumb-link" data-media-id="${esc(mediaId)}" rel="noopener" onclick="return false" title="Loading from Storage..."><img class="media-thumb media-thumb-pending" data-storage-path="${esc(storagePath)}" src="${TRANSPARENT_PIXEL}" alt="" loading="lazy" /></a></div>`;
  }
  if (storagePath) {
    return `<div class="media-thumb-cell"><div class="media-thumb-fallback muted small"><span data-storage-path="${esc(storagePath)}" class="media-file-pending">Resolving file link...</span></div></div>`;
  }
  if (directUrl && asImage) {
    return `<div class="media-thumb-cell"><a href="#" class="media-thumb-link" data-media-id="${esc(mediaId)}" data-media-url="${esc(directUrl)}" onclick="return false"><img class="media-thumb" src="${esc(directUrl)}" alt="" loading="lazy" referrerpolicy="no-referrer" title="View image" /></a></div>`;
  }
  if (directUrl) {
    return `<div class="media-thumb-cell"><div class="media-thumb-fallback"><a href="${esc(directUrl)}" target="_blank" rel="noopener">Open file</a><br /><span class="muted small">${esc(contentType || "file")}</span></div></div>`;
  }
  return `<div class="media-thumb-cell"><div class="media-thumb-fallback media-thumb-fallback-detail">${esc(String(media.downloadError || media.uploadError || "No image URL or storagePath."))}</div></div>`;
}

function mediaCaptionSummary(media) {
  return String(media?.captionText || "").trim() || "(no caption)";
}

function mediaMetaLine(media) {
  const bits = [
    media?.projectId || "-",
    media?.dateKey || "-",
    media?.senderPhone || "-",
    media?.linkedLogEntryId || "-",
  ];
  return `project ${bits[0]} · date ${bits[1]} · from ${bits[2]} · logEntry ${bits[3]}`;
}

function allImageMediaItems(docs) {
  return (docs || []).filter((media) =>
    mediaLooksLikeImage(media, String(media?.contentType || "").trim().toLowerCase())
  );
}

async function hydrateAllMediaThumbs() {
  const pendingImages = document.querySelectorAll("img.media-thumb-pending[data-storage-path]");
  for (const img of pendingImages) {
    const storagePath = img.getAttribute("data-storage-path");
    if (!storagePath) continue;
    try {
      const url = await getCachedStorageDownloadURL(storagePath);
      if (!url) throw new Error("Empty URL from Storage");
      img.src = url;
      img.classList.remove("media-thumb-pending");
      img.removeAttribute("data-storage-path");
      const anchor = img.closest("a.media-thumb-link");
      if (anchor) {
        anchor.dataset.mediaUrl = url;
      }
    } catch (err) {
      img.classList.remove("media-thumb-pending");
      const fallback = document.createElement("div");
      fallback.className = "media-thumb-fallback media-thumb-fallback-detail";
      fallback.textContent = "Could not resolve image URL from Storage.";
      fallback.title = String(err?.message || err);
      const cell = img.closest(".media-thumb-cell");
      if (cell) {
        cell.innerHTML = "";
        cell.appendChild(fallback);
      } else {
        img.replaceWith(fallback);
      }
    }
  }

  const pendingFiles = document.querySelectorAll("span.media-file-pending[data-storage-path]");
  for (const span of pendingFiles) {
    const storagePath = span.getAttribute("data-storage-path");
    if (!storagePath) continue;
    try {
      const url = await getCachedStorageDownloadURL(storagePath);
      if (!url) throw new Error("Empty URL from Storage");
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.target = "_blank";
      anchor.rel = "noopener";
      anchor.textContent = "Open file";
      span.replaceWith(anchor);
    } catch (err) {
      span.textContent = "Could not resolve file URL";
      span.title = String(err?.message || err);
      span.classList.remove("media-file-pending");
    }
  }

  const pendingReports = document.querySelectorAll("a.daily-report-pdf-pending[data-storage-path]");
  for (const anchor of pendingReports) {
    const storagePath = anchor.getAttribute("data-storage-path");
    if (!storagePath) continue;
    try {
      const url = await getCachedStorageDownloadURL(storagePath);
      if (!url) throw new Error("Empty URL from Storage");
      anchor.href = url;
      anchor.textContent = "Open PDF";
      anchor.classList.remove("daily-report-pdf-pending");
      anchor.removeAttribute("data-storage-path");
      anchor.removeAttribute("onclick");
    } catch (err) {
      const wrap = document.createElement("div");
      wrap.innerHTML = `<div class="muted small">Could not resolve PDF from Storage.</div>`;
      anchor.replaceWith(wrap);
      console.warn("gridline: daily report getDownloadURL failed", storagePath, err);
    }
  }

  const pendingStorageLinks = document.querySelectorAll("a.storage-link-pending[data-storage-path]");
  for (const anchor of pendingStorageLinks) {
    const storagePath = anchor.getAttribute("data-storage-path");
    if (!storagePath) continue;
    try {
      const url = await getCachedStorageDownloadURL(storagePath);
      if (!url) throw new Error("Empty URL from Storage");
      anchor.href = url;
      anchor.textContent = anchor.getAttribute("data-ready-label") || "Open file";
      anchor.classList.remove("storage-link-pending");
      anchor.removeAttribute("data-storage-path");
      anchor.removeAttribute("data-ready-label");
      anchor.removeAttribute("onclick");
    } catch (err) {
      anchor.textContent = "Could not resolve file link";
      anchor.title = String(err?.message || err);
      anchor.classList.remove("storage-link-pending");
      anchor.removeAttribute("data-storage-path");
      anchor.removeAttribute("data-ready-label");
    }
  }
}

async function resolveMediaDisplayUrl(media) {
  const storagePath = media?.storagePath ? String(media.storagePath).trim() : "";
  if (storagePath) return getCachedStorageDownloadURL(storagePath);
  const directUrl = media?.downloadURL ? String(media.downloadURL).trim() : "";
  if (directUrl) return directUrl;
  return null;
}

function syncMediaViewerButtons() {
  const hasItems = mediaViewerItems.length > 0;
  if (mediaViewerPrevEl) mediaViewerPrevEl.disabled = !hasItems || mediaViewerIndex <= 0;
  if (mediaViewerNextEl) mediaViewerNextEl.disabled = !hasItems || mediaViewerIndex >= mediaViewerItems.length - 1;
}

async function renderMediaViewer() {
  const media = mediaViewerItems[mediaViewerIndex];
  if (!media) {
    if (mediaViewerImageEl) mediaViewerImageEl.classList.add("hidden");
    if (mediaViewerStatusEl) mediaViewerStatusEl.textContent = "No image selected.";
    if (mediaViewerCaptionEl) mediaViewerCaptionEl.textContent = "";
    if (mediaViewerDetailsEl) mediaViewerDetailsEl.textContent = "";
    if (mediaViewerIndexEl) mediaViewerIndexEl.textContent = "";
    syncMediaViewerButtons();
    return;
  }

  if (mediaViewerImageEl) mediaViewerImageEl.classList.add("hidden");
  if (mediaViewerStatusEl) mediaViewerStatusEl.textContent = "Loading image...";
  if (mediaViewerCaptionEl) mediaViewerCaptionEl.textContent = mediaCaptionSummary(media);
  if (mediaViewerDetailsEl) {
    mediaViewerDetailsEl.textContent =
      `${mediaMetaLine(media)} · message ${media.sourceMessageId || "-"} · media ${media.id || "-"}`;
  }
  if (mediaViewerIndexEl) {
    mediaViewerIndexEl.textContent = `${mediaViewerIndex + 1} / ${mediaViewerItems.length}`;
  }
  syncMediaViewerButtons();

  try {
    const url = await resolveMediaDisplayUrl(media);
    if (!url) throw new Error("No image URL available.");
    if (mediaViewerImageEl) {
      mediaViewerImageEl.src = url;
      mediaViewerImageEl.classList.remove("hidden");
    }
    if (mediaViewerStatusEl) mediaViewerStatusEl.textContent = "";
  } catch (err) {
    if (mediaViewerStatusEl) {
      mediaViewerStatusEl.textContent = `Could not load image: ${err?.message || err}`;
    }
  }
}

function closeMediaViewer() {
  if (mediaViewerBackdropEl) {
    mediaViewerBackdropEl.classList.add("hidden");
    mediaViewerBackdropEl.setAttribute("aria-hidden", "true");
  }
}

async function openMediaViewerById(mediaId) {
  const items = allImageMediaItems(mediaCache);
  const index = items.findIndex((media) => String(media.id || "") === String(mediaId || ""));
  if (index < 0) return;
  mediaViewerItems = items;
  mediaViewerIndex = index;
  if (mediaViewerBackdropEl) {
    mediaViewerBackdropEl.classList.remove("hidden");
    mediaViewerBackdropEl.setAttribute("aria-hidden", "false");
  }
  await renderMediaViewer();
}

async function stepMediaViewer(delta) {
  if (!mediaViewerItems.length) return;
  const nextIndex = mediaViewerIndex + delta;
  if (nextIndex < 0 || nextIndex >= mediaViewerItems.length) return;
  mediaViewerIndex = nextIndex;
  await renderMediaViewer();
}

function groupMediaBySourceMessage(docs) {
  const grouped = new Map();
  for (const media of docs) {
    const key = media.sourceMessageId || `orphan-${media.id}`;
    if (!grouped.has(key)) grouped.set(key, []);
    grouped.get(key).push(media);
  }
  for (const items of grouped.values()) {
    items.sort((a, b) => (a.mediaIndex ?? 0) - (b.mediaIndex ?? 0));
  }
  return [...grouped.entries()].sort((a, b) => {
    const ta = a[1][0]?.createdAt?.seconds ?? 0;
    const tb = b[1][0]?.createdAt?.seconds ?? 0;
    return tb - ta;
  });
}

function renderMediaPanel() {
  if (!mediaEl) return;
  if (!mediaCache.length) {
    mediaEl.innerHTML = '<div class="row-item muted">No media records yet. Send an MMS to the Twilio number.</div>';
    return;
  }
  const imageItems = allImageMediaItems(mediaCache);
  const galleryBlock = `
    <div class="media-library-section">
      <div class="media-library-heading">All uploaded images</div>
      <div class="muted small">${esc(String(imageItems.length))} image(s). Click any image to view it full screen and move next or back.</div>
      <div class="media-gallery-grid">${imageItems.map((media) => mediaThumbOrFallback(media)).join("")}</div>
    </div>`;
  const groupedBlock = `
    <div class="media-library-section">
      <div class="media-library-heading">Grouped by source message</div>
      ${groupMediaBySourceMessage(mediaCache)
        .map(([sourceId, items]) => {
          const first = items[0];
          const meta = [
            `project: ${esc(first.projectId || "-")}`,
            `date: ${esc(first.dateKey || "-")}`,
            `from: ${esc(first.senderPhone || "-")}`,
            `msg doc: ${esc(sourceId)}`,
            `logEntry: ${esc(first.linkedLogEntryId || "-")}`,
          ].join(" · ");
          return `
            <div class="media-group">
              <div class="media-group-head">${meta}</div>
              <div class="muted small">${esc((first.captionText || "").slice(0, 200) || "(no caption)")}</div>
              <div class="media-thumb-grid">${items.map((media) => mediaThumbOrFallback(media)).join("")}</div>
            </div>`;
        })
        .join("")}
    </div>`;
  mediaEl.innerHTML = galleryBlock + groupedBlock;
  scheduleHydrateMediaThumbs();
}

function renderLogEntriesWithMedia() {
  if (!logEntriesEl) return;
  const mediaByLog = {};
  for (const media of mediaCache) {
    if (!media.linkedLogEntryId) continue;
    if (!mediaByLog[media.linkedLogEntryId]) mediaByLog[media.linkedLogEntryId] = [];
    mediaByLog[media.linkedLogEntryId].push(media);
  }
  if (!logEntriesCache.length) {
    logEntriesEl.innerHTML =
      '<div class="row-item muted">No log entries yet. Send field SMS or use log safety:, log delay:, etc.</div>';
    return;
  }
  logEntriesEl.innerHTML = logEntriesCache
    .map((entry) => {
      const ai = entry.aiEnhanced
        ? '<span class="pill pill-ai">AI+</span>'
        : entry.aiError
          ? '<span class="pill pill-warn">AI enh err</span>'
          : "";
      const sections = Array.isArray(entry.dailySummarySections)
        ? entry.dailySummarySections.join(", ")
        : "";
      const inclusion =
        entry.includeInDailySummary === false
          ? '<span class="pill pill-warn">excl. day sum.</span>'
          : '<span class="pill pill-ai">in day log</span>';
      const text = entry.summaryText || entry.normalizedText || entry.rawText || "";
      const thumbs = Array.isArray(mediaByLog[entry.id]) ? mediaByLog[entry.id] : [];
      const entryTime = entry.shortcutEventAtIso || entry.shortcutEventAtMs || entry.createdAt;
      const entryTimeZone =
        typeof entry.shortcutTimezone === "string" && entry.shortcutTimezone.trim() ? entry.shortcutTimezone.trim() : "";
      return `
        <div class="row-item">
          <span class="pill pill-issue">${esc(entry.category || "-")}</span>${ai}${inclusion}
          <div class="mono">${fmtTime(entryTime, { timeZone: entryTimeZone || undefined })} · ${esc(
            entry.dateKey || ""
          )}</div>
          <div class="muted small">Sections: ${esc(sections || "-")} · status ${esc(entry.status || "-")} · openItem ${entry.openItem ? "yes" : "no"} · id <span class="mono">${esc(entry.id)}</span></div>
          <div>${esc(text.slice(0, 220))}${text.length > 220 ? "..." : ""}</div>
          ${thumbs.length ? `<div class="log-entry-thumbs">${thumbs.map((media) => mediaThumbOrFallback(media)).join("")}</div>` : ""}
          <div class="muted small">${esc(entry.senderPhone || "")} · project ${esc(entry.projectSlug || "-")}</div>
        </div>`;
    })
    .join("");
  scheduleHydrateMediaThumbs();
}

/** "Mon Oct 19" for a "2026-10-19" day key. */
function briefingDayLabel(dayKey) {
  const d = new Date(`${dayKey}T12:00:00Z`);
  return Number.isNaN(d.getTime()) ? String(dayKey || "") : d.toLocaleDateString("en-US", { timeZone: "UTC", weekday: "short", month: "short", day: "numeric" }).replace(",", "");
}

function briefingLink(url) {
  return /^https:\/\//.test(String(url || "")) ? ` <a href="${esc(url)}" target="_blank" rel="noopener">open</a>` : "";
}

function renderBriefingDetail(b) {
  const sections = (Array.isArray(b.sections) ? b.sections : [])
    .map((sec) => {
      const items = Array.isArray(sec.items) ? sec.items : [];
      return `<h4>${esc(sec.title)}</h4>${
        items.length
          ? `<ul>${items.map((i) => `<li>${i.lead ? `<strong>${esc(i.lead)}</strong>: ` : ""}${esc(i.text)}${briefingLink(i.link)}</li>`).join("")}</ul>`
          : '<p class="muted small">Nothing to report.</p>'
      }`;
    })
    .join("");
  return `<h3>${esc(b.title || "")}</h3><p class="muted small">Written ${esc(b.writtenAt || "")}</p>${
    b.headline ? `<p class="briefing-headline">${esc(b.headline)}</p>` : ""
  }${sections}`;
}

function renderBriefings() {
  if (!briefingCardEl) return;
  briefingCardEl.hidden = !briefingsCache.length;
  if (!briefingsCache.length) {
    if (briefingListEl) briefingListEl.innerHTML = "";
    if (briefingViewEl) briefingViewEl.innerHTML = "";
    return;
  }
  const shown = briefingsCache.filter((b) => briefingFilter === "all" || b.kind === briefingFilter);
  if (!shown.some((b) => b.id === selectedBriefingId)) selectedBriefingId = shown.length ? shown[0].id : "";
  document.querySelectorAll("[data-briefing-filter]").forEach((btn) => {
    btn.setAttribute("aria-pressed", String(btn.dataset.briefingFilter === briefingFilter));
  });
  briefingListEl.innerHTML = shown.length
    ? shown
        .map(
          (b) => `
        <button type="button" class="row-item briefing-row${b.id === selectedBriefingId ? " is-selected" : ""}" data-briefing-id="${esc(b.id)}">
          <span class="pill ${b.kind === "wrapup" ? "pill-outbound" : "pill-inbound"}">${b.kind === "wrapup" ? "Wrap-up" : "Briefing"}</span>
          <strong>${esc(briefingDayLabel(b.dayKey))}</strong>
          <span class="muted small">${esc(b.headline || "")}</span>
        </button>`
        )
        .join("")
    : '<div class="row-item muted small">None yet.</div>';
  const selected = shown.find((b) => b.id === selectedBriefingId);
  briefingViewEl.innerHTML = selected ? renderBriefingDetail(selected) : "";
}

briefingCardEl?.addEventListener("click", (event) => {
  const filter = event.target.closest("[data-briefing-filter]");
  if (filter) {
    briefingFilter = filter.dataset.briefingFilter;
    renderBriefings();
    return;
  }
  const row = event.target.closest("[data-briefing-id]");
  if (row) {
    selectedBriefingId = row.dataset.briefingId;
    renderBriefings();
  }
});

function bindQuery(q, targetEl, render, onDocs, label = "") {
  return onSnapshot(
    q,
    (snap) => {
      setStatusOk();
      const docs = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
      targetEl.innerHTML = render(docs);
      if (typeof onDocs === "function") onDocs(docs);
    },
    (err) => {
      const message = label ? `${label}: ${err.message}` : err.message;
      setStatusError(message);
      targetEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
    }
  );
}

function stopAdminListeners() {
  for (const unsub of appUnsubscribers) {
    try {
      if (typeof unsub === "function") unsub();
    } catch (_) {}
  }
  appUnsubscribers = [];
}

function startAdminListeners() {
  stopAdminListeners();
  const isAdmin = roleAtLeastClient(currentUserRole(), "admin");
  const isManagement = roleAtLeastClient(currentUserRole(), "management");
  const projectSlugs = currentUserProjectSlugs().slice(0, 10);
  const userEmail = currentUserEmail();
  const managedProjectSlugs = currentUserManagedProjectSlugs();
  const managedProjectKeys = currentUserScopedProjectKeys();

  // The member's own briefings; anyone else's query simply returns none.
  if (userEmail && briefingCardEl) {
    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "docksteaderBriefings"), where("memberEmail", "==", userEmail), orderBy("createdAt", "desc"), limit(60)),
        (snap) => {
          briefingsCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          renderBriefings();
        },
        (err) => console.warn("docksteaderBriefings", err && err.message)
      )
    );
  }

  const renderReports = (docs) => {
    const sorted = [...docs].sort((a, b) => {
      const aTs = a.createdAt && a.createdAt.seconds ? a.createdAt.seconds : 0;
      const bTs = b.createdAt && b.createdAt.seconds ? b.createdAt.seconds : 0;
      return bTs - aTs;
    });
    if (!sorted.length) {
      return '<div class="row-item muted">No PDF reports yet.</div>';
    }
    return sorted
      .map((report) => {
        let link = "";
        if (report.id) {
          link = `<div class="daily-report-pdf-row"><a href="#" data-report-collection="dailyReports" data-report-id="${esc(report.id)}" onclick="return window.gridlineOpenProtectedReport(this)">Open PDF</a></div>`;
        }
        const appLink =
          report.appURL && String(report.appURL).trim()
            ? `<div class="muted small"><a href="${esc(String(report.appURL).trim())}" rel="noopener">Open in app</a></div>`
            : "";
        const err =
          report.downloadUrlError
            ? `<div class="muted small">Signed URL error: ${esc(String(report.downloadUrlError).slice(0, 200))}</div>`
            : "";
        const weatherDebug = report.weatherSnapshot
          ? `<div class="muted small">${esc(formatReportWeatherDebug(report.weatherSnapshot))}</div>`
          : "";
        const projectLabel =
          report.projectName || report.projectId || (report.reportType === "journal" ? "personal journal" : "-");
        return `
          <div class="row-item" data-report-id="${esc(report.id)}">
            <div class="mono">${fmtTime(report.createdAt)}</div>
            <div class="muted small">${esc(report.phoneE164 || "-")} · ${esc(report.reportType || "dailySiteLog")} · ${esc(projectLabel)} · ${esc(report.dateKey || report.dateRangeStartKey || "")}</div>
            <div>${link}</div>
            ${appLink}
            ${err}
            ${weatherDebug}
          </div>`;
      })
      .join("");
  };

  if (isAdmin) {
    appUnsubscribers.push(
      bindQuery(
        query(collection(db, "messages"), orderBy("createdAt", "desc"), limit(40)),
        messagesEl,
        (docs) => {
          const textDocs = docs.filter(isTextMessage);
          if (!textDocs.length) {
            return '<div class="row-item muted">No messages yet.</div>';
          }
          return textDocs
            .map((msg) => renderMessageRow(msg, { mediaLabel: "MMS", showPhotoStrip: true }))
            .join("");
      },
        (docs) => {
          messagesCache = docs;
          voiceMessagesCache = sortByCreatedAtDesc(docs.filter(isVoiceMessage));
          renderDashboard();
          renderVoiceMessages();
          renderCommunicationFeed();
          scheduleHydrateMediaThumbs();
        },
        "messages"
      )
    );
    if (shortcutEventsEl) {
      appUnsubscribers.push(
        bindQuery(
          query(collection(db, "iosShortcutEvents"), orderBy("createdAt", "desc"), limit(80)),
          shortcutEventsEl,
          () => renderShortcutEvents(),
          (docs) => {
            shortcutEventsCache = docs;
            renderShortcutEvents();
            renderCommunicationFeed();
          },
          "iosShortcutEvents"
        )
      );
    } else {
      shortcutEventsCache = [];
      renderCommunicationFeed();
    }

    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "smsUsers"), orderBy("updatedAt", "desc"), limit(50)),
        (snap) => {
          setStatusOk();
          const docs = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          smsUsersCache = docs;
          syncDailyPdfPhoneSelect(docs);
          syncProjectPhoneSelect(docs);
          syncAssistantComposerPhoneSelect(docs);
          usersEl.innerHTML = !docs.length
            ? '<div class="row-item muted">No users yet (text the Twilio number once).</div>'
            : docs
                .map(
                  (user) => `
                    <div class="row-item">
                      <span class="pill pill-user">user</span>
                      <div class="mono"><strong>${esc(user.phoneE164 || user.id)}</strong></div>
                      <div>Active project: ${esc(user.activeProjectSlug || "-")}</div>
                      <div>Projects: ${esc(String(userProjectSlugs(user).length || 0))}</div>
                      <div>Role: ${esc(user.role || "-")}</div>
                      <div class="muted small">Updated: ${fmtTime(user.updatedAt)}</div>
                    </div>`
                )
                .join("");
          renderProjectManager();
          renderDashboard();
        },
        (err) => {
          const message = `smsUsers: ${err.message}`;
          setStatusError(message);
          usersEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );

    appUnsubscribers.push(
      bindQuery(
        query(collection(db, "issueLogs"), orderBy("createdAt", "desc"), limit(30)),
        issuesEl,
        (docs) =>
          !docs.length
            ? '<div class="row-item muted">No issue logs yet. SMS: log issue: ...</div>'
            : docs
                .map(
                  (log) => `
                    <div class="row-item">
                      <span class="pill pill-issue">${esc(log.type)}</span>
                      <div class="mono">${fmtTime(log.createdAt)}</div>
                      <div>${esc(log.message)}</div>
                      <div class="muted small">${esc(log.phoneE164)} · project ${esc(log.projectSlug || "-")}</div>
                    </div>`
                )
                .join(""),
        (docs) => {
          issueLogsCache = docs;
        },
        "issueLogs"
      )
    );

    appUnsubscribers.push(
      bindQuery(
        query(collection(db, "summaries"), orderBy("createdAt", "desc"), limit(15)),
        summariesEl,
        (docs) =>
          !docs.length
            ? '<div class="row-item muted">No saved rollups yet. SMS: daily summary</div>'
            : docs
                .map(
                  (summary) => `
                    <div class="row-item">
                      <div class="mono">${fmtTime(summary.createdAt)}</div>
                      <div class="muted small">${esc(summary.phoneE164)} · ${esc(summary.projectSlug || "no project")}</div>
                      <div>${esc(summary.summaryText)}</div>
                    </div>`
                )
                .join(""),
        (docs) => {
          summariesCache = docs;
        },
        "summaries"
      )
    );

    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "media"), orderBy("createdAt", "desc")),
        (snap) => {
          setStatusOk();
          mediaCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          renderMediaPanel();
          renderLogEntriesWithMedia();
          renderVoiceMessages();
          renderVoiceRecordings();
        },
        (err) => {
          const message = `media: ${err.message}`;
          setStatusError(message);
          mediaEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );

    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "logEntries"), orderBy("createdAt", "desc"), limit(60)),
        (snap) => {
          setStatusOk();
          logEntriesCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          renderLogEntriesWithMedia();
        },
        (err) => {
          const message = `logEntries: ${err.message}`;
          setStatusError(message);
          logEntriesEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );

    if (appMembersEl) {
      appUnsubscribers.push(
        onSnapshot(
          query(collection(db, "appMembers"), orderBy("updatedAt", "desc"), limit(100)),
          (snap) => {
            setStatusOk();
            appMembersCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
            renderAppMembersList();
          },
          (err) => {
            const message = `appMembers: ${err.message}`;
            setStatusError(message);
            appMembersEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
          }
        )
      );
    }
  } else {
    messagesCache = [];
    voiceMessagesCache = [];
    smsUsersCache = [];
    issueLogsCache = [];
    summariesCache = [];
    mediaCache = [];
    logEntriesCache = [];
    if (messagesEl) messagesEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    if (voiceMessagesEl) {
      voiceMessagesEl.innerHTML = isManagement
        ? '<div class="row-item muted small">Loading voice activity...</div>'
        : '<div class="row-item muted small">Management-only section.</div>';
    }
    if (voiceRecordingsEl) {
      voiceRecordingsEl.innerHTML = isManagement
        ? '<div class="row-item muted small">Loading recordings...</div>'
        : '<div class="row-item muted small">Management-only section.</div>';
    }
    if (usersEl) usersEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    if (issuesEl) issuesEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    if (summariesEl) summariesEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    if (mediaEl) {
      mediaEl.innerHTML = isManagement
        ? '<div class="row-item muted small">Loading project media...</div>'
        : '<div class="row-item muted small">Admin-only section.</div>';
    }
    if (homeTodosEl) {
      homeTodosEl.innerHTML = isManagement
        ? '<div class="row-item muted small">Loading home todo items...</div>'
        : '<div class="row-item muted small">Management-only section.</div>';
    }
    if (logEntriesEl) logEntriesEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    if (appMembersEl) appMembersEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    if (shortcutEventsEl) {
      shortcutEventsEl.innerHTML = '<div class="row-item muted small">Admin-only section.</div>';
    }
  }

  if (!isAdmin && isManagement) {
    const smsUsersQuery = currentUserAllProjects()
      ? query(collection(db, "smsUsers"), limit(100))
      : projectSlugs.length
        ? query(collection(db, "smsUsers"), where("activeProjectSlug", "in", projectSlugs), limit(100))
        : null;
    if (smsUsersQuery) {
      appUnsubscribers.push(
        onSnapshot(
          smsUsersQuery,
          (snap) => {
            setStatusOk();
            smsUsersCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
            syncAssistantComposerPhoneSelect(smsUsersCache);
            renderAssistantComposer();
          },
          (err) => {
            const message = `smsUsers: ${err.message}`;
            setStatusError(message);
            smsUsersCache = [];
            syncAssistantComposerPhoneSelect([]);
          }
        )
      );
    } else {
      smsUsersCache = [];
      syncAssistantComposerPhoneSelect([]);
    }

    const mergeScopedDocs = (byQuery) => {
      const merged = new Map();
      for (const docs of byQuery.values()) {
        for (const row of docs) {
          if (!row || !row.id) continue;
          merged.set(row.id, row);
        }
      }
      return Array.from(merged.values()).sort((a, b) => {
        const aTs = a.createdAt && a.createdAt.seconds ? a.createdAt.seconds : 0;
        const bTs = b.createdAt && b.createdAt.seconds ? b.createdAt.seconds : 0;
        return bTs - aTs;
      });
    };

    if (currentUserAllProjects()) {
      appUnsubscribers.push(
        onSnapshot(
          query(collection(db, "messages"), orderBy("createdAt", "desc"), limit(120)),
          (snap) => {
            setStatusOk();
            const docs = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
            voiceMessagesCache = docs.filter(isVoiceMessage);
            renderVoiceMessages();
          },
          (err) => {
            const message = `voice messages: ${err.message}`;
            setStatusError(message);
            voiceMessagesCache = [];
            if (voiceMessagesEl) voiceMessagesEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
          }
        )
      );
    } else if (managedProjectKeys.length) {
      const voiceByQuery = new Map();
      const syncScopedVoice = () => {
        voiceMessagesCache = mergeScopedDocs(voiceByQuery).filter(isVoiceMessage);
        renderVoiceMessages();
      };
      const watchScopedVoice = (queryKey, voiceQuery) => {
        appUnsubscribers.push(
          onSnapshot(
            voiceQuery,
            (snap) => {
              setStatusOk();
              voiceByQuery.set(
                queryKey,
                snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }))
              );
              syncScopedVoice();
            },
            (err) => {
              const message = `voice(${queryKey}): ${err.message}`;
              setStatusError(message);
              voiceByQuery.delete(queryKey);
              syncScopedVoice();
              if (voiceMessagesEl) voiceMessagesEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
            }
          )
        );
      };

      for (const projectKey of managedProjectKeys) {
        watchScopedVoice(
          `projectSlug:${projectKey}`,
          query(collection(db, "messages"), where("projectSlug", "==", projectKey), limit(100))
        );
      }
    } else {
      voiceMessagesCache = [];
      renderVoiceMessages();
    }

    if (currentUserAllProjects()) {
      appUnsubscribers.push(
        onSnapshot(
          query(collection(db, "media"), orderBy("createdAt", "desc")),
          (snap) => {
            setStatusOk();
            mediaCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
            renderMediaPanel();
            renderVoiceMessages();
            renderVoiceRecordings();
          },
          (err) => {
            const message = `media: ${err.message}`;
            setStatusError(message);
            mediaCache = [];
            if (mediaEl) mediaEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
            if (voiceRecordingsEl) voiceRecordingsEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
          }
        )
      );
    } else if (managedProjectKeys.length) {
      const mediaByQuery = new Map();
      const syncScopedMedia = () => {
        mediaCache = mergeScopedDocs(mediaByQuery);
        renderMediaPanel();
        renderVoiceMessages();
        renderVoiceRecordings();
      };
      const watchScopedMedia = (queryKey, mediaQuery) => {
        appUnsubscribers.push(
          onSnapshot(
            mediaQuery,
            (snap) => {
              setStatusOk();
              mediaByQuery.set(
                queryKey,
                snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }))
              );
              syncScopedMedia();
            },
            (err) => {
              const message = `media(${queryKey}): ${err.message}`;
              setStatusError(message);
              mediaByQuery.delete(queryKey);
              syncScopedMedia();
              if (mediaEl) mediaEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
            }
          )
        );
      };

      for (const projectKey of managedProjectKeys) {
        watchScopedMedia(
          `projectId:${projectKey}`,
          query(collection(db, "media"), where("projectId", "==", projectKey), limit(100))
        );
        watchScopedMedia(
          `projectSlug:${projectKey}`,
          query(collection(db, "media"), where("projectSlug", "==", projectKey), limit(100))
        );
      }
    } else {
      mediaCache = [];
      renderMediaPanel();
    }
  }

  if (isManagement) {
    appUnsubscribers.push(
      onSnapshot(
        query(
          collection(db, "projectTodos"),
          orderBy("createdAt", "desc"),
          limit(500)
        ),
        (snap) => {
          setStatusOk();
          homeTodosCache = snap.docs
            .map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }))
            .filter((todo) => normalizeProjectSlugClient(todo.projectSlug) === "home");
          renderHomeTodos();
        },
        (err) => {
          const message = `projectTodos: ${err.message}`;
          setStatusError(message);
          homeTodosCache = [];
          if (homeTodosEl) homeTodosEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );
    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "todoTaxonomy"), limit(500)),
        (snap) => {
          setStatusOk();
          todoTaxonomyCache = snap.docs
            .map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }))
            .filter((entry) => normalizeProjectSlugClient(entry.projectSlug) === "home");
          renderHomeTodos();
        },
        (err) => {
          const message = `todoTaxonomy: ${err.message}`;
          setStatusError(message);
          todoTaxonomyCache = [];
          renderHomeTodos();
        }
      )
    );
  } else {
    homeTodosCache = [];
    todoTaxonomyCache = [];
    if (homeTodosEl) homeTodosEl.innerHTML = '<div class="row-item muted small">Management-only section.</div>';
  }

  if (isManagement) {
    const todayKey = todayDateKeyEastern();
    const weekStartKey = startOfWeekDateKeyClient(todayKey);
    const payStartKey = biweeklyPayPeriodStartKeyClient(todayKey) || todayKey;

    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "labourers"), orderBy("updatedAt", "desc"), limit(100)),
        (snap) => {
          setStatusOk();
          labourersCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          renderLabourPanel();
        },
        (err) => {
          const message = `labourers: ${err.message}`;
          setStatusError(message);
          labourersCache = [];
          renderLabourPanel();
          if (labourersEl) labourersEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );

    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "labourReports"), orderBy("createdAt", "desc"), limit(50)),
        (snap) => {
          setStatusOk();
          labourReportsCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          renderLabourPanel();
        },
        (err) => {
          const message = `labourReports: ${err.message}`;
          setStatusError(message);
          labourReportsCache = [];
          renderLabourPanel();
          if (labourReportsEl) labourReportsEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );

    const labourBillingEl = document.getElementById("labourBillingReports");
    if (labourBillingEl) {
      appUnsubscribers.push(
        bindQuery(
          query(collection(db, "labourBillingReports"), orderBy("updatedAt", "desc"), limit(200)),
          labourBillingEl,
          renderLabourBillingReports,
          null,
          "labourBillingReports"
        )
      );
    }

    appUnsubscribers.push(
      onSnapshot(
        query(collection(db, "labourEntries"), orderBy("createdAt", "desc"), limit(100)),
        (snap) => {
          setStatusOk();
          labourEntriesCache = snap.docs.map((docSnap) => normalizeLabourEntryClient({ id: docSnap.id, ...docSnap.data() }));
          renderLabourPanel();
        },
        (err) => {
          const message = `labourEntries: ${err.message}`;
          setStatusError(message);
          labourEntriesCache = [];
          renderLabourPanel();
          if (labourEntriesEl) labourEntriesEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
        }
      )
    );

    appUnsubscribers.push(
      onSnapshot(
        query(
          collection(db, "labourEntries"),
          where("reportDateKey", "==", todayKey),
          orderBy("createdAt", "asc"),
          limit(5000)
        ),
        (snap) => {
          setStatusOk();
          labourTodayCache = snap.docs.map((docSnap) => normalizeLabourEntryClient({ id: docSnap.id, ...docSnap.data() }));
          renderLabourSummary();
        },
        (err) => {
          const message = `labourEntries(today): ${err.message}`;
          setStatusError(message);
          labourTodayCache = [];
          renderLabourSummary();
        }
      )
    );

    appUnsubscribers.push(
      onSnapshot(
        query(
          collection(db, "labourEntries"),
          where("reportDateKey", ">=", weekStartKey),
          where("reportDateKey", "<=", todayKey),
          orderBy("reportDateKey", "asc"),
          orderBy("createdAt", "asc"),
          limit(5000)
        ),
        (snap) => {
          setStatusOk();
          labourWeekCache = snap.docs.map((docSnap) => normalizeLabourEntryClient({ id: docSnap.id, ...docSnap.data() }));
          renderLabourSummary();
        },
        (err) => {
          const message = `labourEntries(week): ${err.message}`;
          setStatusError(message);
          labourWeekCache = [];
          renderLabourSummary();
        }
      )
    );

    appUnsubscribers.push(
      onSnapshot(
        query(
          collection(db, "labourEntries"),
          where("reportDateKey", ">=", payStartKey),
          where("reportDateKey", "<=", todayKey),
          orderBy("reportDateKey", "asc"),
          orderBy("createdAt", "asc"),
          limit(5000)
        ),
        (snap) => {
          setStatusOk();
          labourPayCache = snap.docs.map((docSnap) => normalizeLabourEntryClient({ id: docSnap.id, ...docSnap.data() }));
          renderLabourSummary();
        },
        (err) => {
          const message = `labourEntries(pay): ${err.message}`;
          setStatusError(message);
          labourPayCache = [];
          renderLabourSummary();
        }
      )
    );
  } else {
    labourersCache = [];
    labourEntriesCache = [];
    labourReportsCache = [];
    labourTodayCache = [];
    labourWeekCache = [];
    labourPayCache = [];
    renderLabourPanel();
  }

  const projectQuery = isAdmin || currentUserAllProjects()
    ? collection(db, "projects")
    : null;
  if (projectQuery) {
    appUnsubscribers.push(
      onSnapshot(
        projectQuery,
          (snap) => {
            setStatusOk();
            projectsCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
            renderProjectManager();
            renderProjectNotesRequestForm();
            refreshDailyPdfProjectOptions(findUserByPhone(document.getElementById("dailyPdfPhone")?.value));
            renderDashboard();
            renderLabourPanel();
          },
        (err) => {
          const message = `projects: ${err.message}`;
          setStatusError(message);
          const ownedList = document.getElementById("projectOwnedList");
          const result = document.getElementById("projectManagerResult");
          if (ownedList) ownedList.innerHTML = `<div class="muted small">${esc(message)}</div>`;
          if (result) {
            result.textContent = `Could not load projects: ${err.message}`;
            result.className = "project-manager-result err";
          }
        }
      )
    );
  } else if (projectSlugs.length) {
    const scopedProjectDocs = new Map();
    const renderScopedProjects = () => {
      projectsCache = Array.from(scopedProjectDocs.values());
      renderProjectManager();
      renderProjectNotesRequestForm();
      refreshDailyPdfProjectOptions(findUserByPhone(document.getElementById("dailyPdfPhone")?.value));
      syncDailyPdfPhoneFromAccess();
      renderDashboard();
      renderLabourPanel();
    };
    for (const projectSlug of projectSlugs) {
      appUnsubscribers.push(
        onSnapshot(
          doc(db, "projects", projectSlug),
          (snap) => {
            setStatusOk();
            if (snap.exists()) {
              scopedProjectDocs.set(snap.id, { id: snap.id, ...snap.data() });
            } else {
              scopedProjectDocs.delete(projectSlug);
            }
            renderScopedProjects();
          },
          (err) => {
            const message = `projects/${projectSlug}: ${err.message}`;
            setStatusError(message);
            const ownedList = document.getElementById("projectOwnedList");
            const result = document.getElementById("projectManagerResult");
            if (ownedList) ownedList.innerHTML = `<div class="muted small">${esc(message)}</div>`;
            if (result) {
              result.textContent = `Could not load project ${projectSlug}: ${err.message}`;
              result.className = "project-manager-result err";
            }
          }
        )
      );
    }
  } else {
    projectsCache = [];
    renderProjectNotesRequestForm();
  }

  const reportsQuery = isAdmin
    ? query(collection(db, "dailyReports"), orderBy("createdAt", "desc"))
    : currentUserAllProjects()
      ? query(collection(db, "dailyReports"), limit(100))
      : null;
  if (reportsQuery) {
    appUnsubscribers.push(
      bindQuery(
        reportsQuery,
        dailyReportsEl,
        renderReports,
        (docs) => {
          dailyReportsCache = docs;
          renderProjectNotesRequestForm();
          renderDashboard();
          scheduleHydrateMediaThumbs();
          refreshDailyReportTitleEditor();
          void maybeOpenPendingReportLink();
        },
        "dailyReports"
      )
    );
  } else if (projectSlugs.length) {
    const scopedReports = new Map();
    const renderScopedReports = () => {
      const mergedDocs = Array.from(scopedReports.values());
      dailyReportsCache = mergedDocs;
      if (dailyReportsEl) dailyReportsEl.innerHTML = renderReports(mergedDocs);
      renderProjectNotesRequestForm();
      renderDashboard();
      scheduleHydrateMediaThumbs();
      refreshDailyReportTitleEditor();
      syncDailyPdfPhoneFromAccess();
      void maybeOpenPendingReportLink();
    };
    for (const projectSlug of projectSlugs) {
      const reportsByProjectIdQuery = query(
        collection(db, "dailyReports"),
        where("projectId", "==", projectSlug),
        limit(100)
      );
      appUnsubscribers.push(
        onSnapshot(
          reportsByProjectIdQuery,
          (snap) => {
            setStatusOk();
            for (const docSnap of snap.docs) {
              scopedReports.set(docSnap.id, { id: docSnap.id, ...docSnap.data() });
            }
            renderScopedReports();
          },
          (err) => {
            const message = `dailyReports(projectId=${projectSlug}): ${err.message}`;
            setStatusError(message);
            if (dailyReportsEl) dailyReportsEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
          }
        )
      );
    }
  } else {
    dailyReportsCache = [];
    if (dailyReportsEl) dailyReportsEl.innerHTML = '<div class="row-item muted">No assigned project reports yet.</div>';
    renderProjectNotesRequestForm();
    refreshDailyReportTitleEditor();
  }

  let noteRequestsQuery = null;
  if (isAdmin) {
    noteRequestsQuery = query(collection(db, "projectNoteEditRequests"), orderBy("createdAt", "desc"), limit(100));
  } else if (currentUserCanApproveNotes() && (projectSlugs.length || currentUserAllProjects())) {
    noteRequestsQuery = currentUserAllProjects()
      ? query(collection(db, "projectNoteEditRequests"), orderBy("createdAt", "desc"), limit(100))
      : query(collection(db, "projectNoteEditRequests"), where("projectSlug", "in", projectSlugs), limit(100));
  } else if (userEmail) {
    noteRequestsQuery = query(collection(db, "projectNoteEditRequests"), where("requestedByEmail", "==", userEmail), limit(100));
  }
  if (noteRequestsQuery) {
    appUnsubscribers.push(
      onSnapshot(
        noteRequestsQuery,
        (snap) => {
          setStatusOk();
          projectNoteRequestsCache = snap.docs.map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }));
          projectNoteRequestsCache.sort((a, b) => {
            const aTs = a.createdAt && a.createdAt.seconds ? a.createdAt.seconds : 0;
            const bTs = b.createdAt && b.createdAt.seconds ? b.createdAt.seconds : 0;
            return bTs - aTs;
          });
          renderProjectNoteRequests();
        },
        (err) => {
          const message = `projectNoteEditRequests: ${err.message}`;
          setStatusError(message);
          if (projectNoteEditRequestsEl) {
            projectNoteEditRequestsEl.innerHTML = `<div class="row-item muted small">${esc(message)}</div>`;
          }
        }
      )
    );
  } else {
    projectNoteRequestsCache = [];
    renderProjectNoteRequests();
  }
}

function viewAllowedForCurrentRole(viewName) {
  const panel = pagePanels.find((item) => item.getAttribute("data-view-panel") === viewName);
  const minimumRole = panel ? panel.getAttribute("data-min-role") : "";
  return !minimumRole || roleAtLeastClient(currentUserRole(), minimumRole);
}

function syncAccessControlledUi() {
  const role = currentUserRole();
  for (const link of pageNavLinks) {
    const minimumRole = link.getAttribute("data-min-role");
    link.classList.toggle("hidden", !!minimumRole && !roleAtLeastClient(role, minimumRole));
  }
  for (const panel of pagePanels) {
    const minimumRole = panel.getAttribute("data-min-role");
    panel.dataset.accessHidden = minimumRole && !roleAtLeastClient(role, minimumRole) ? "true" : "false";
  }
  for (const node of Array.from(document.querySelectorAll("[data-min-role]"))) {
    const minimumRole = node.getAttribute("data-min-role");
    node.classList.toggle("hidden", !!minimumRole && !roleAtLeastClient(role, minimumRole));
  }
}

function applyView(viewName) {
  const fallbacks = ["dashboard", "assistant", "todo", "lookahead", "communications", "webhook", "voice", "messages", "reports", "labour", "procore", "tools", "approvals"];
  const fallbackView = fallbacks.find((candidate) => viewAllowedForCurrentRole(candidate)) || "reports";
  const resolvedView = viewAllowedForCurrentRole(viewName) ? viewName : fallbackView;
  if (appPanelEl) appPanelEl.dataset.activeView = resolvedView;
  for (const panel of pagePanels) {
    const panelView = panel.getAttribute("data-view-panel");
    const blocked = panel.dataset.accessHidden === "true";
    panel.classList.toggle("hidden", blocked || panelView !== resolvedView);
  }
  for (const link of pageNavLinks) {
    const navView = resolvedView === "lookahead-update" ? "lookahead" : resolvedView;
    link.classList.toggle("active", link.getAttribute("data-view-link") === navView && !link.classList.contains("hidden"));
  }
}

function parseQueryInput(value) {
  const raw = String(value || "").trim().replace(/^\?/, "");
  const params = new URLSearchParams();
  if (!raw) return params;
  for (const part of raw.split("&")) {
    if (!part.trim()) continue;
    const [key, ...rest] = part.split("=");
    const cleanKey = decodeURIComponent(String(key || "").trim());
    if (!cleanKey) continue;
    params.append(cleanKey, decodeURIComponent(rest.join("=")));
  }
  return params;
}

function formatBytes(value) {
  const bytes = Number(value);
  if (!Number.isFinite(bytes) || bytes < 0) return "";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

async function procoreFetchJson(url, options = {}) {
  const user = auth.currentUser;
  if (!user) {
    throw new Error("Sign in with an admin or management account first.");
  }
  const idToken = await user.getIdToken();
  const response = await fetch(url, {
    ...options,
    headers: {
      ...(options.headers || {}),
      Authorization: `Bearer ${idToken}`,
      Accept: "application/json",
    },
  });
  const payload = await response.json().catch(() => ({}));
  if (!response.ok || payload.ok === false) {
    const message = payload?.error?.message || payload?.message || response.statusText || "Procore request failed";
    throw new Error(message);
  }
  return payload;
}

function procoreCompanyIdFromUi() {
  const select = document.getElementById("procoreCompanySelect");
  return String(select && select.value ? select.value : selectedProcoreProject?.company_id || "").trim();
}

function procoreProjectIdFromUi() {
  const select = document.getElementById("procoreProjectSelect");
  return String(select && select.value ? select.value : selectedProcoreProject?.project_id || "").trim();
}

function setProcoreSelectionMessage(message) {
  const result = document.getElementById("procoreSelectionResult");
  if (result) result.textContent = message;
}

function renderProcoreCompanyOptions(selectedCompanyId = "") {
  const select = document.getElementById("procoreCompanySelect");
  if (!select) return;
  select.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.textContent = procoreCompaniesCache.length ? "Choose a company" : "Load companies first";
  select.appendChild(placeholder);
  for (const company of procoreCompaniesCache) {
    const id = company && company.id != null ? String(company.id) : "";
    if (!id) continue;
    const option = document.createElement("option");
    option.value = id;
    option.textContent = `${company.name || "Unnamed company"} (${id})`;
    option.dataset.companyName = company.name || "";
    select.appendChild(option);
  }
  if (selectedCompanyId) select.value = String(selectedCompanyId);
}

function renderProcoreProjectOptions(selectedProjectId = "") {
  const select = document.getElementById("procoreProjectSelect");
  if (!select) return;
  select.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.textContent = procoreProjectsCache.length ? "Choose a project" : "Load projects first";
  select.appendChild(placeholder);
  for (const project of procoreProjectsCache) {
    const id = project && project.id != null ? String(project.id) : "";
    if (!id) continue;
    const option = document.createElement("option");
    option.value = id;
    option.textContent = `${project.name || project.display_name || "Unnamed project"} (${id})`;
    option.dataset.projectName = project.name || project.display_name || "";
    option.dataset.projectNumber = project.project_number || "";
    select.appendChild(option);
  }
  if (selectedProjectId) select.value = String(selectedProjectId);
}

function selectedProcoreCompanyName() {
  const select = document.getElementById("procoreCompanySelect");
  const option = select && select.selectedOptions && select.selectedOptions[0];
  return option ? option.dataset.companyName || option.textContent.replace(/\s+\([^)]*\)\s*$/, "") : "";
}

function selectedProcoreProjectDetails() {
  const select = document.getElementById("procoreProjectSelect");
  const option = select && select.selectedOptions && select.selectedOptions[0];
  return {
    id: procoreProjectIdFromUi(),
    name: option ? option.dataset.projectName || option.textContent.replace(/\s+\([^)]*\)\s*$/, "") : "",
    projectNumber: option ? option.dataset.projectNumber || "" : "",
  };
}

async function loadProcoreSelection() {
  const payload = await procoreFetchJson("/api/procore/selection");
  selectedProcoreProject = payload.selected || null;
  if (selectedProcoreProject) {
    setProcoreSelectionMessage(
      `Selected: ${selectedProcoreProject.company_name || selectedProcoreProject.company_id} / ${selectedProcoreProject.project_name || selectedProcoreProject.project_id}`
    );
  } else {
    setProcoreSelectionMessage("No Procore project selected yet.");
  }
  return payload;
}

async function loadProcoreCompanies() {
  setProcoreSelectionMessage("Loading Procore companies...");
  const params = new URLSearchParams({ path: "/rest/v1.0/companies" });
  const payload = await procoreFetchJson(`/api/procore/data?${params.toString()}`);
  procoreCompaniesCache = Array.isArray(payload.data) ? payload.data : [];
  renderProcoreCompanyOptions(selectedProcoreProject?.company_id || "");
  setProcoreSelectionMessage(`Loaded ${procoreCompaniesCache.length} Procore companies.`);
  return procoreCompaniesCache;
}

async function loadProcoreProjects() {
  const companyId = procoreCompanyIdFromUi();
  if (!companyId) {
    setProcoreSelectionMessage("Choose a Procore company first.");
    return [];
  }
  setProcoreSelectionMessage("Loading Procore projects...");
  let params = new URLSearchParams({
    path: "/rest/v1.1/projects",
    company_id: companyId,
  });
  let payload;
  try {
    payload = await procoreFetchJson(`/api/procore/data?${params.toString()}`);
  } catch (err) {
    params = new URLSearchParams({
      path: "/rest/v1.0/projects",
      company_id: companyId,
    });
    try {
      payload = await procoreFetchJson(`/api/procore/data?${params.toString()}`);
    } catch (_) {
      throw err;
    }
  }
  procoreProjectsCache = Array.isArray(payload.data) ? payload.data : [];
  renderProcoreProjectOptions(selectedProcoreProject?.project_id || "");
  setProcoreSelectionMessage(`Loaded ${procoreProjectsCache.length} Procore projects.`);
  return procoreProjectsCache;
}

async function saveProcoreSelection() {
  const companyId = procoreCompanyIdFromUi();
  const project = selectedProcoreProjectDetails();
  if (!companyId || !project.id) {
    setProcoreSelectionMessage("Choose both a Procore company and project before saving.");
    return;
  }
  setProcoreSelectionMessage("Saving selected Procore project...");
  const payload = await procoreFetchJson("/api/procore/selection", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      company_id: companyId,
      company_name: selectedProcoreCompanyName(),
      project_id: project.id,
      project_name: project.name,
      project_number: project.projectNumber,
    }),
  });
  selectedProcoreProject = payload.selected || null;
  setProcoreSelectionMessage(
    `Saved: ${selectedProcoreProject?.company_name || companyId} / ${selectedProcoreProject?.project_name || project.id}`
  );
}

async function fetchProcoreData() {
  const pathInput = document.getElementById("procoreDataPath");
  const queryInput = document.getElementById("procoreDataQuery");
  const result = document.getElementById("procoreDataResult");
  const output = document.getElementById("procoreJsonOutput");
  if (!pathInput || !queryInput || !result || !output) return;
  const path = String(pathInput.value || "").trim();
  if (!path.startsWith("/rest/")) {
    result.textContent = "Use a Procore REST path starting with /rest/.";
    return;
  }
  result.textContent = "Fetching Procore data...";
  output.textContent = "{}";
  try {
    const params = parseQueryInput(queryInput.value);
    params.set("path", path);
    const payload = await procoreFetchJson(`/api/procore/data?${params.toString()}`);
    lastProcoreDataPayload = payload;
    const pretty = JSON.stringify(payload, null, 2);
    output.textContent = pretty;
    result.textContent = `Loaded ${path}${pretty ? ` (${formatBytes(new Blob([pretty]).size)})` : ""}.`;
  } catch (err) {
    lastProcoreDataPayload = null;
    result.textContent = `Failed: ${formatUiError(err)}`;
  }
}

function downloadProcoreJson() {
  const output = document.getElementById("procoreJsonOutput");
  const pathInput = document.getElementById("procoreDataPath");
  if (!output) return;
  const body = output.textContent || JSON.stringify(lastProcoreDataPayload || {}, null, 2);
  const safePath = String(pathInput?.value || "procore")
    .replace(/^\/+/, "")
    .replace(/[^a-z0-9_-]+/gi, "-")
    .replace(/^-|-$/g, "")
    .toLowerCase() || "procore";
  const blob = new Blob([body], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = `${safePath}-${new Date().toISOString().slice(0, 10)}.json`;
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}

function initProcoreDataBrowser() {
  const pathInput = document.getElementById("procoreDataPath");
  const queryInput = document.getElementById("procoreDataQuery");
  const fetchButton = document.getElementById("procoreFetchData");
  const copyButton = document.getElementById("procoreCopyJson");
  const downloadButton = document.getElementById("procoreDownloadJson");
  const result = document.getElementById("procoreDataResult");
  const output = document.getElementById("procoreJsonOutput");
  const companySelect = document.getElementById("procoreCompanySelect");
  const projectSelect = document.getElementById("procoreProjectSelect");
  const loadCompaniesButton = document.getElementById("procoreLoadCompanies");
  const loadProjectsButton = document.getElementById("procoreLoadProjects");
  const saveSelectionButton = document.getElementById("procoreSaveSelection");
  const connectButton = document.getElementById("procoreConnect");
  if (!pathInput || !queryInput || !fetchButton || !copyButton || !downloadButton || !result || !output) return;

  if (connectButton) {
    connectButton.addEventListener("click", async () => {
      try {
        connectButton.disabled = true;
        const payload = await procoreFetchJson("/api/procore/login?format=json");
        if (!payload.authorization_url) throw new Error("Procore authorization URL was not returned.");
        window.location.assign(payload.authorization_url);
      } catch (err) {
        setProcoreSelectionMessage(`Connect failed: ${formatUiError(err)}`);
      } finally {
        connectButton.disabled = false;
      }
    });
  }

  void loadProcoreSelection().catch((err) => {
    setProcoreSelectionMessage(`Selection load failed: ${formatUiError(err)}`);
  });
  if (loadCompaniesButton) {
    loadCompaniesButton.addEventListener("click", () => {
      void loadProcoreCompanies().catch((err) => {
        setProcoreSelectionMessage(`Failed: ${formatUiError(err)}`);
      });
    });
  }
  if (loadProjectsButton) {
    loadProjectsButton.addEventListener("click", () => {
      void loadProcoreProjects().catch((err) => {
        setProcoreSelectionMessage(`Failed: ${formatUiError(err)}`);
      });
    });
  }
  if (saveSelectionButton) {
    saveSelectionButton.addEventListener("click", () => {
      void saveProcoreSelection().catch((err) => {
        setProcoreSelectionMessage(`Failed: ${formatUiError(err)}`);
      });
    });
  }
  if (companySelect) {
    companySelect.addEventListener("change", () => {
      procoreProjectsCache = [];
      renderProcoreProjectOptions("");
      if (queryInput.value.includes("company_id=") || pathInput.value === "/rest/v1.1/projects") {
        queryInput.value = companySelect.value ? `company_id=${companySelect.value}` : "";
      }
    });
  }
  if (projectSelect) {
    projectSelect.addEventListener("change", () => {
      const companyId = procoreCompanyIdFromUi();
      const projectId = procoreProjectIdFromUi();
      if (companyId && projectId && queryInput.value.includes("project_id=")) {
        queryInput.value = `company_id=${companyId}&project_id=${projectId}`;
      }
    });
  }

  fetchButton.addEventListener("click", () => {
    void fetchProcoreData();
  });
  for (const button of Array.from(document.querySelectorAll("[data-procore-preset]"))) {
    button.addEventListener("click", () => {
      pathInput.value = button.getAttribute("data-procore-preset") || "";
      const queryPreset = button.getAttribute("data-procore-query") || "";
      queryInput.value = queryPreset === "selected-company"
        ? (procoreCompanyIdFromUi() ? `company_id=${procoreCompanyIdFromUi()}` : "")
        : queryPreset;
      void fetchProcoreData();
    });
  }
  copyButton.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(output.textContent || "");
      result.textContent = "Copied Procore JSON.";
    } catch (err) {
      result.textContent = `Copy failed: ${formatUiError(err)}`;
    }
  });
  downloadButton.addEventListener("click", downloadProcoreJson);
}

function initNavigation() {
  syncAccessControlledUi();
  applyView(currentRequestedView());
  window.addEventListener("hashchange", () => {
    applyView(currentRequestedView());
  });
  for (const button of quickViewButtons) {
    button.addEventListener("click", () => {
      const view = button.getAttribute("data-view-target");
      if (view) window.location.hash = view;
    });
  }
}

function initMediaViewer() {
  if (!mediaEl || !mediaViewerBackdropEl) return;

  mediaEl.addEventListener("click", async (event) => {
    const link = event.target.closest("a.media-thumb-link[data-media-id]");
    if (!link) return;
    event.preventDefault();
    await openMediaViewerById(link.getAttribute("data-media-id"));
  });

  if (mediaViewerCloseEl) {
    mediaViewerCloseEl.addEventListener("click", () => closeMediaViewer());
  }
  if (mediaViewerPrevEl) {
    mediaViewerPrevEl.addEventListener("click", () => {
      void stepMediaViewer(-1);
    });
  }
  if (mediaViewerNextEl) {
    mediaViewerNextEl.addEventListener("click", () => {
      void stepMediaViewer(1);
    });
  }
  mediaViewerBackdropEl.addEventListener("click", (event) => {
    if (event.target === mediaViewerBackdropEl) closeMediaViewer();
  });
  window.addEventListener("keydown", (event) => {
    if (mediaViewerBackdropEl.classList.contains("hidden")) return;
    if (event.key === "Escape") {
      closeMediaViewer();
    } else if (event.key === "ArrowLeft") {
      event.preventDefault();
      void stepMediaViewer(-1);
    } else if (event.key === "ArrowRight") {
      event.preventDefault();
      void stepMediaViewer(1);
    }
  });
}

function initDailyReportTitleEditor() {
  const btn = document.getElementById("reportTitleSaveBtn");
  const select = document.getElementById("reportTitleEditSelect");
  const input = document.getElementById("reportTitleEditInput");
  const result = document.getElementById("reportTitleEditResult");
  if (!btn || !select || !input) return;
  btn.addEventListener("click", async () => {
    const reportId = String(select.value || "").trim();
    const reportTitle = String(input.value || "").trim();
    if (!reportId) {
      if (result) {
        result.textContent = "Select a report first.";
        result.className = "daily-pdf-result err";
      }
      return;
    }
    if (!reportTitle) {
      if (result) {
        result.textContent = "Enter a title.";
        result.className = "daily-pdf-result err";
      }
      return;
    }
    btn.disabled = true;
    if (result) {
      result.textContent = "Saving...";
      result.className = "daily-pdf-result muted small";
    }
    try {
      const tokenInput = document.getElementById("dailyPdfToken");
      const token = tokenInput && tokenInput.value ? tokenInput.value.trim() : "";
      const payload = { reportId, reportTitle };
      if (token) payload.token = token;
      await callDashboardFunction("updateDailyReportCallable", payload);
      if (result) {
        result.textContent = "Title updated.";
        result.className = "daily-pdf-result ok";
      }
      input.value = "";
    } catch (err) {
      if (result) {
        result.textContent = `Failed: ${err?.message || err}`;
        result.className = "daily-pdf-result err";
      }
    } finally {
      btn.disabled = false;
    }
  });
}

function initDailyPdfFromDashboard() {
  const phoneSelect = document.getElementById("dailyPdfPhone");
  const projectInput = document.getElementById("dailyPdfProject");
  const reportTypeSelect = document.getElementById("dailyPdfReportType");
  const dateInput = document.getElementById("dailyPdfDate");
  const tokenInput = document.getElementById("dailyPdfToken");
  const button = document.getElementById("dailyPdfBtn");
  const output = document.getElementById("dailyPdfResult");
  if (!phoneSelect || !projectInput || !reportTypeSelect || !dateInput || !button || !output) return;

  if (!dateInput.value) dateInput.value = todayDateKeyEastern();

  function isJournalReportSelected() {
    return (reportTypeSelect.value || "dailySiteLog") === "journal";
  }

  phoneSelect.addEventListener("change", () => {
    const user = findUserByPhone(phoneSelect.value);
    projectInput.value = user ? user.activeProjectSlug || "" : "";
    refreshDailyPdfProjectOptions(user);
  });

  button.addEventListener("click", async () => {
    const phoneE164 = String(phoneSelect.value || "").trim();
    if (!phoneE164) {
      output.textContent = "Select a phone number.";
      output.className = "daily-pdf-result err";
      return;
    }

    button.disabled = true;
    output.textContent = "Generating...";
    output.className = "daily-pdf-result muted small";

    const user = findUserByPhone(phoneSelect.value);
    let projectSlug =
      normalizeProjectSlugClient(projectInput.value.trim()) ||
      (user ? normalizeProjectSlugClient(user.activeProjectSlug || "") : "");
    const accessible = user ? getAccessibleProjectsForUser(user).map((p) => normalizeProjectSlugClient(p.slug || p.id)) : [];
    if (!projectSlug && accessible.length === 1) {
      projectSlug = accessible[0];
    }
    if (!projectSlug && !isJournalReportSelected()) {
      output.textContent =
        "Enter or pick a project slug (datalist). Daily site logs need a project so all field data for that site is included.";
      output.className = "daily-pdf-result err";
      button.disabled = false;
      return;
    }
    projectInput.value = projectSlug;

    const payload = {
      phoneE164,
      reportType: reportTypeSelect.value || "dailySiteLog",
      reportDateKey: dateInput.value || todayDateKeyEastern(),
    };
    if (projectSlug) payload.projectSlug = projectSlug;
    const token = tokenInput.value.trim();
    if (token) payload.token = token;

    try {
      const result = await callDashboardFunction("generateDailyReportPdfCallable", payload);
      const lines = [`${payload.reportType} report created for ${payload.reportDateKey}.`];
      if (result.appURL) lines.push(`Open in app: ${result.appURL}`);
      if (result.downloadURL) lines.push(`Download: ${result.downloadURL}`);
      if (result.downloadUrlError) lines.push(`Signed URL failed: ${result.downloadUrlError}`);
      if (!result.downloadURL && result.storagePath) lines.push(`Storage path: ${result.storagePath}`);
      lines.push(`Report id: ${result.reportId || "-"}`);
      output.textContent = lines.join("\n");
      output.className = "daily-pdf-result ok";
    } catch (err) {
      output.textContent = `Failed: ${err?.message || err}`;
      output.className = "daily-pdf-result err";
    } finally {
      button.disabled = false;
    }
  });
}

function initProjectManager() {
  const phoneSelect = document.getElementById("projectPhone");
  const activeSelect = document.getElementById("projectActiveSelect");
  const setButton = document.getElementById("projectSetActiveBtn");
  const saveLogoButton = document.getElementById("projectSaveLogoBtn");
  const uploadLogoButton = document.getElementById("projectUploadLogoBtn");
  const savePdfPushButton = document.getElementById("projectSavePdfPushBtn");
  const slugInput = document.getElementById("projectCreateSlug");
  const nameInput = document.getElementById("projectCreateName");
  const locationInput = document.getElementById("projectCreateLocation");
  const logoInput = document.getElementById("projectLogoStoragePath");
  const logoFileInput = document.getElementById("projectLogoUpload");
  const pdfPushEnabledInput = document.getElementById("projectPdfPushEnabled");
  const pdfPushReportTypeInput = document.getElementById("projectPdfPushReportType");
  const pdfPushTimeInput = document.getElementById("projectPdfPushTime");
  const pdfPushAudienceInput = document.getElementById("projectPdfPushAudience");
  const pdfPushResult = document.getElementById("projectPdfPushResult");
  const pdfPushPresetButton = document.getElementById("projectPdfPushPresetBtn");
  const tokenInput = document.getElementById("projectActionToken");
  const createButton = document.getElementById("projectCreateBtn");
  const result = document.getElementById("projectManagerResult");
  if (!phoneSelect || !activeSelect || !setButton || !slugInput || !nameInput || !createButton || !result) return;

  let slugTouched = false;
  slugInput.addEventListener("input", () => {
    slugTouched = slugInput.value.trim() !== "";
    slugInput.value = normalizeProjectSlugClient(slugInput.value);
  });
  nameInput.addEventListener("input", () => {
    if (!slugTouched) slugInput.value = normalizeProjectSlugClient(nameInput.value);
  });
  phoneSelect.addEventListener("change", () => renderProjectManager());
  activeSelect.addEventListener("change", () => {
    setButton.disabled = !(phoneSelect.value && activeSelect.value);
    if (saveLogoButton) saveLogoButton.disabled = !(phoneSelect.value && activeSelect.value);
    if (uploadLogoButton) uploadLogoButton.disabled = !(phoneSelect.value && activeSelect.value);
    renderProjectManager();
  });
  if (logoFileInput) logoFileInput.addEventListener("change", () => renderProjectManager());
  if (pdfPushPresetButton && pdfPushEnabledInput && pdfPushReportTypeInput && pdfPushTimeInput && pdfPushAudienceInput) {
    pdfPushPresetButton.addEventListener("click", () => {
      pdfPushEnabledInput.value = "true";
      pdfPushReportTypeInput.value = "journal";
      pdfPushTimeInput.value = "21:00";
      pdfPushAudienceInput.value = "management";
      if (pdfPushResult) {
        pdfPushResult.textContent = "Preset loaded: nightly journal at 21:00 to management. Click save to apply it.";
        pdfPushResult.className = "project-manager-result muted small";
      }
    });
  }

  setButton.addEventListener("click", async () => {
    const phoneE164 = String(phoneSelect.value || "").trim();
    const projectSlug = normalizeProjectSlugClient(activeSelect.value);
    if (!phoneE164 || !projectSlug) {
      result.textContent = "Select a phone and project first.";
      result.className = "project-manager-result err";
      return;
    }
    setButton.disabled = true;
    result.textContent = "Saving active project...";
    result.className = "project-manager-result muted small";
    try {
      const payload = { phoneE164, projectSlug };
      const token = tokenInput.value.trim();
      if (token) payload.token = token;
      const data = await callDashboardFunction("setActiveProjectCallable", payload);
      result.textContent = `Active project set to ${data.projectName || data.projectSlug} (${data.projectSlug}).`;
      result.className = "project-manager-result ok";
      const dailyPhone = document.getElementById("dailyPdfPhone");
      const dailyProject = document.getElementById("dailyPdfProject");
      if (dailyPhone && dailyProject && dailyPhone.value === phoneE164) {
        dailyProject.value = data.projectSlug;
      }
    } catch (err) {
      result.textContent = `Failed: ${err?.message || err}`;
      result.className = "project-manager-result err";
    } finally {
      setButton.disabled = false;
    }
  });

  createButton.addEventListener("click", async () => {
    const phoneE164 = String(phoneSelect.value || "").trim();
    const projectSlug = normalizeProjectSlugClient(slugInput.value);
    const projectName = String(nameInput.value || "").trim();
    const location = String(locationInput?.value || "").trim();
    if (!phoneE164) {
      result.textContent = "Select a phone first.";
      result.className = "project-manager-result err";
      return;
    }
    if (!projectSlug) {
      result.textContent = "Enter a project slug.";
      result.className = "project-manager-result err";
      return;
    }
    if (!projectName) {
      result.textContent = "Enter a project name.";
      result.className = "project-manager-result err";
      return;
    }

    createButton.disabled = true;
    result.textContent = "Creating project...";
    result.className = "project-manager-result muted small";
    try {
      const payload = { phoneE164, projectSlug, projectName, location };
      if (logoInput && String(logoInput.value || "").trim()) {
        payload.reportLogoStoragePath = String(logoInput.value || "").trim();
      }
      const token = tokenInput.value.trim();
      if (token) payload.token = token;
      const data = await callDashboardFunction("createUserProjectCallable", payload);
      result.textContent = `Created ${data.projectName || data.projectSlug} (${data.projectSlug}) and made it active.`;
      result.className = "project-manager-result ok";
      slugInput.value = "";
      nameInput.value = "";
      if (locationInput) locationInput.value = "";
      if (logoInput) logoInput.value = "";
      slugTouched = false;
      const dailyPhone = document.getElementById("dailyPdfPhone");
      const dailyProject = document.getElementById("dailyPdfProject");
      if (dailyPhone && dailyProject && dailyPhone.value === phoneE164) {
        dailyProject.value = data.projectSlug;
      }
    } catch (err) {
      result.textContent = `Failed: ${err?.message || err}`;
      result.className = "project-manager-result err";
    } finally {
      createButton.disabled = false;
      renderProjectManager();
    }
  });

  if (saveLogoButton) {
    saveLogoButton.addEventListener("click", async () => {
      const phoneE164 = String(phoneSelect.value || "").trim();
      const projectSlug = normalizeProjectSlugClient(activeSelect.value);
      if (!phoneE164 || !projectSlug) {
        result.textContent = "Select a phone and project first.";
        result.className = "project-manager-result err";
        return;
      }
      saveLogoButton.disabled = true;
      result.textContent = "Saving report logo...";
      result.className = "project-manager-result muted small";
      try {
        const payload = {
          phoneE164,
          projectSlug,
          reportLogoStoragePath: logoInput ? String(logoInput.value || "").trim() : "",
        };
        const token = tokenInput.value.trim();
        if (token) payload.token = token;
        const data = await callDashboardFunction("updateProjectReportLogoCallable", payload);
        result.textContent = data.reportLogoStoragePath
          ? `Saved logo path for ${data.projectName || data.projectSlug}.`
          : `Cleared logo path for ${data.projectName || data.projectSlug}.`;
        result.className = "project-manager-result ok";
      } catch (err) {
        result.textContent = `Failed: ${err?.message || err}`;
        result.className = "project-manager-result err";
      } finally {
        renderProjectManager();
      }
    });
  }

      if (uploadLogoButton && logoFileInput) {
    uploadLogoButton.addEventListener("click", async () => {
      const phoneE164 = String(phoneSelect.value || "").trim();
      const projectSlug = normalizeProjectSlugClient(activeSelect.value);
      const file = logoFileInput.files && logoFileInput.files[0] ? logoFileInput.files[0] : null;
      if (!phoneE164 || !projectSlug) {
        result.textContent = "Select a phone and project first.";
        result.className = "project-manager-result err";
        return;
      }
      if (!file) {
        result.textContent = "Choose a logo file first.";
        result.className = "project-manager-result err";
        return;
      }

      uploadLogoButton.disabled = true;
      result.textContent = "Uploading logo...";
      result.className = "project-manager-result muted small";
      try {
        const safeFile = await normalizeImageForPdf(file, { preferredType: "image/png" });
        const storagePath = [
          "branding",
          "projects",
          sanitizeStorageSegment(projectSlug, "project"),
          `logo-${Date.now()}-${sanitizeStorageSegment(safeFile.name || "logo.png", "logo.png")}`,
        ].join("/");
        const uploaded = await uploadFileToStorage(storagePath, safeFile);
        if (logoInput) logoInput.value = uploaded.storagePath;
        const payload = {
          phoneE164,
          projectSlug,
          reportLogoStoragePath: uploaded.storagePath,
        };
        const token = tokenInput.value.trim();
        if (token) payload.token = token;
        const data = await callDashboardFunction("updateProjectReportLogoCallable", payload);
        result.textContent = `Uploaded and saved logo for ${data.projectName || data.projectSlug}.`;
        result.className = "project-manager-result ok";
        logoFileInput.value = "";
      } catch (err) {
        result.textContent = `Failed: ${err?.message || err}`;
        result.className = "project-manager-result err";
      } finally {
        renderProjectManager();
      }
    });
  }

  if (savePdfPushButton && pdfPushEnabledInput && pdfPushReportTypeInput && pdfPushTimeInput && pdfPushAudienceInput) {
    savePdfPushButton.addEventListener("click", async () => {
      const phoneE164 = String(phoneSelect.value || "").trim();
      const projectSlug = normalizeProjectSlugClient(activeSelect.value);
      if (!phoneE164 || !projectSlug) {
        if (pdfPushResult) {
          pdfPushResult.textContent = "Select a phone and project first.";
          pdfPushResult.className = "project-manager-result err";
        }
        return;
      }

      savePdfPushButton.disabled = true;
      if (pdfPushResult) {
        pdfPushResult.textContent = "Saving auto PDF push settings...";
        pdfPushResult.className = "project-manager-result muted small";
      }
      try {
        const payload = {
          phoneE164,
          projectSlug,
          pdfPushSettings: {
            enabled: pdfPushEnabledInput.value !== "false",
            reportType: pdfPushReportTypeInput.value || "journal",
            scheduleTimeLocal: String(pdfPushTimeInput.value || "21:00").trim() || "21:00",
            audience: pdfPushAudienceInput.value || "management",
          },
        };
        const token = tokenInput.value.trim();
        if (token) payload.token = token;
        const data = await callDashboardFunction("updateProjectPdfPushSettingsCallable", payload);
        const saved = normalizeProjectPdfPushSettingsClient(data.pdfPushSettings);
        if (pdfPushResult) {
          pdfPushResult.textContent = saved.enabled
            ? `Saved auto PDF push for ${data.projectName || data.projectSlug}: ${saved.reportType} at ${saved.scheduleTimeLocal} to ${saved.audience === "project_users" ? "project users" : "management"}.`
            : `Disabled auto PDF push for ${data.projectName || data.projectSlug}.`;
          pdfPushResult.className = "project-manager-result ok";
        }
      } catch (err) {
        if (pdfPushResult) {
          pdfPushResult.textContent = `Failed: ${err?.message || err}`;
          pdfPushResult.className = "project-manager-result err";
        }
      } finally {
        renderProjectManager();
      }
    });
  }
}

function initMemberManager() {
  const emailInput = document.getElementById("memberEmail");
  const displayNameInput = document.getElementById("memberDisplayName");
  const companyInput = document.getElementById("memberCompany");
  const approvedPhoneInput = document.getElementById("memberApprovedPhone");
  const roleInput = document.getElementById("memberRole");
  const projectsInput = document.getElementById("memberProjects");
  const activeInput = document.getElementById("memberActive");
  const allProjectsInput = document.getElementById("memberAllProjects");
  const canApproveNotesInput = document.getElementById("memberCanApproveNotes");
  const saveButton = document.getElementById("memberSaveBtn");
  const result = document.getElementById("memberManagerResult");
  if (!emailInput || !approvedPhoneInput || !roleInput || !saveButton || !result) return;

  const loadMemberIntoForm = (email) => {
    const target = String(email || "").trim().toLowerCase();
    if (!target) return;
    const member = appMembersCache.find((item) => String(item.email || item.id || "").trim().toLowerCase() === target);
    if (!member) return;
    emailInput.value = String(member.email || member.id || "").trim().toLowerCase();
    displayNameInput.value = String(member.displayName || "").trim();
    companyInput.value = String(member.company || "").trim();
    approvedPhoneInput.value = String(member.approvedPhoneE164 || "").trim();
    roleInput.value = normalizeRoleClient(member.role);
    projectsInput.value = Array.isArray(member.projectSlugs) ? member.projectSlugs.join(", ") : "";
    activeInput.checked = member.active !== false;
    allProjectsInput.checked = member.allProjects === true;
    canApproveNotesInput.checked = member.canApproveNotes === true;
    result.textContent = `Editing ${emailInput.value}`;
    result.className = "project-manager-result muted small";
  };

  const clearMemberForm = () => {
    emailInput.value = "";
    if (displayNameInput) displayNameInput.value = "";
    if (companyInput) companyInput.value = "";
    approvedPhoneInput.value = "";
    if (projectsInput) projectsInput.value = "";
    if (activeInput) activeInput.checked = true;
    if (allProjectsInput) allProjectsInput.checked = false;
    if (canApproveNotesInput) canApproveNotesInput.checked = false;
    roleInput.value = "user";
  };

  const deleteMember = async (email) => {
    const target = String(email || "").trim().toLowerCase();
    if (!target) return;
    if (target === currentUserEmail()) {
      result.textContent = "You cannot delete your own member record.";
      result.className = "project-manager-result err";
      return;
    }
    const member = appMembersCache.find((item) => String(item.email || item.id || "").trim().toLowerCase() === target);
    const label = (member && (member.displayName || member.email || member.id)) || target;
    const confirmed = window.confirm(
      `Delete ${label} from Team? This removes their app member access. SMS history stays in Firestore.`
    );
    if (!confirmed) return;

    result.textContent = `Deleting ${target}...`;
    result.className = "project-manager-result muted small";
    try {
      const data = await callDashboardFunction("deleteAppMemberCallable", { email: target });
      if (String(emailInput.value || "").trim().toLowerCase() === target) {
        clearMemberForm();
      }
      result.textContent = `Deleted ${data.email}.`;
      result.className = "project-manager-result ok";
    } catch (err) {
      result.textContent = `Failed: ${formatUiError(err)}`;
      result.className = "project-manager-result err";
    }
  };

  if (appMembersEl && !appMembersEl.dataset.editBinding) {
    const handleMemberPick = (target) => {
      if (target.closest("[data-member-delete]")) return;
      const editButton = target.closest("[data-member-edit]");
      if (editButton) {
        loadMemberIntoForm(editButton.getAttribute("data-member-edit"));
        return;
      }
      if (target.closest("button")) return;
      const row = target.closest("[data-member-email]");
      if (!row) return;
      loadMemberIntoForm(row.getAttribute("data-member-email"));
    };
    appMembersEl.addEventListener("click", async (event) => {
      const deleteButton = event.target.closest("[data-member-delete]");
      if (deleteButton) {
        await deleteMember(deleteButton.getAttribute("data-member-delete"));
        return;
      }
      handleMemberPick(event.target);
    });
    appMembersEl.addEventListener("keydown", (event) => {
      if (event.key !== "Enter" && event.key !== " ") return;
      if (event.target.closest("button")) return;
      handleMemberPick(event.target);
    });
    appMembersEl.dataset.editBinding = "true";
  }

  saveButton.addEventListener("click", async () => {
    const email = String(emailInput.value || "").trim().toLowerCase();
    if (!email) {
      result.textContent = "Enter an email address.";
      result.className = "project-manager-result err";
      return;
    }
    const approvedPhoneE164 = String(approvedPhoneInput.value || "").trim();
    if (!approvedPhoneE164) {
      result.textContent = "Enter an approved phone number.";
      result.className = "project-manager-result err";
      return;
    }
    saveButton.disabled = true;
    result.textContent = "Saving member...";
    result.className = "project-manager-result muted small";
    try {
      const payload = {
        email,
        displayName: String(displayNameInput.value || "").trim(),
        company: String(companyInput.value || "").trim(),
        approvedPhoneE164,
        role: String(roleInput.value || "user").trim(),
        active: !!activeInput.checked,
        allProjects: !!allProjectsInput.checked,
        canApproveNotes: !!canApproveNotesInput.checked,
        projectSlugs: String(projectsInput.value || "")
          .split(",")
          .map((value) => normalizeProjectSlugClient(value))
          .filter(Boolean),
      };
      const data = await callDashboardFunction("upsertAppMemberCallable", payload);
      result.textContent = `Saved ${data.email} as ${data.role} with approved phone ${data.approvedPhoneE164}.`;
      result.className = "project-manager-result ok";
      clearMemberForm();
    } catch (err) {
      result.textContent = `Failed: ${formatUiError(err)}`;
      result.className = "project-manager-result err";
    } finally {
      saveButton.disabled = false;
    }
  });
}

function initLabourPage() {
  const phoneInput = document.getElementById("labourerPhone");
  const nameInput = document.getElementById("labourerName");
  const projectsInput = document.getElementById("labourerProjects");
  const activeInput = document.getElementById("labourerActive");
  const saveButton = document.getElementById("labourerSaveBtn");
  const deleteButton = document.getElementById("labourerDeleteBtn");
  const labourReportPhoneSelect = document.getElementById("labourReportLabourerPhone");
  const labourReportProjectInput = document.getElementById("labourReportProject");
  const labourReportStartInput = document.getElementById("labourReportStart");
  const labourReportEndInput = document.getElementById("labourReportEnd");
  const labourReportTitleInput = document.getElementById("labourReportTitle");
  const labourReportTokenInput = document.getElementById("labourReportToken");
  const labourReportTodayBtn = document.getElementById("labourReportTodayBtn");
  const labourReportWeekBtn = document.getElementById("labourReportWeekBtn");
  const labourReportPayBtn = document.getElementById("labourReportPayBtn");
  const labourReportGenerateBtn = document.getElementById("labourReportGenerateBtn");
  const labourReportResult = document.getElementById("labourReportResult");
  const labourerResult = document.getElementById("labourerManagerResult");
  if (!phoneInput || !nameInput || !saveButton || !deleteButton || !labourReportGenerateBtn || !labourReportResult) return;

  syncLabourReportDateDefaults();
  bindLabourReview(document.getElementById("labourReview"), callDashboardFunction);
  const labourCodedReportBtn = document.getElementById("labourCodedReportBtn");
  if (labourCodedReportBtn) {
    labourCodedReportBtn.addEventListener("click", async () => {
      const startKey = String(labourReportStartInput?.value || "").trim() || todayDateKeyEastern();
      const endKey = String(labourReportEndInput?.value || "").trim() || startKey;
      if (startKey > endKey) {
        labourReportResult.textContent = "Start date must be before end date.";
        labourReportResult.className = "daily-pdf-result err";
        return;
      }
      const payload = { startKey, endKey, supervisor: String(document.getElementById("labourCodedSupervisor")?.value || "").trim() };
      const labourerPhone = String(labourReportPhoneSelect?.value || "").trim();
      const projectSlug = normalizeProjectSlugClient(String(labourReportProjectInput?.value || "").trim());
      const token = String(labourReportTokenInput?.value || "").trim();
      if (labourerPhone) payload.labourerPhone = labourerPhone;
      if (projectSlug) payload.projectSlug = projectSlug;
      if (token) payload.token = token;
      labourCodedReportBtn.disabled = true;
      labourReportResult.textContent = "Generating activity report...";
      labourReportResult.className = "daily-pdf-result muted small";
      try {
        const data = await callDashboardFunction("generateCodedLabourReportCallable", payload);
        const lines = [`Activity report for ${startKey === endKey ? startKey : `${startKey} to ${endKey}`}.`];
        lines.push(`Daily sheets: ${Number(data.sheets) || 0} · Hours: ${formatHoursClient(Number(data.totalHours) || 0)}h · Winter Heat (extra): ${formatHoursClient(Number(data.winterHeatHours) || 0)}h`);
        if (Array.isArray(data.pending) && data.pending.length) {
          lines.push(`Not included, still waiting for review: ${data.pending.map((p) => `${p.labourer} ${p.dateKey} (${formatHoursClient(p.hours)}h)`).join(", ")}`);
        }
        if (data.accessURL) lines.push(`Download: ${data.accessURL}`);
        labourReportResult.textContent = lines.join("\n");
        labourReportResult.className = "daily-pdf-result ok";
      } catch (err) {
        labourReportResult.textContent = `Failed: ${formatUiError(err)}`;
        labourReportResult.className = "daily-pdf-result err";
      } finally {
        labourCodedReportBtn.disabled = false;
      }
    });
  }
  if (!String(labourReportTitleInput?.value || "").trim()) {
    labourReportTitleInput.value = "Labour Hours Report";
  }

  if (labourersEl && !labourersEl.dataset.labourBinding) {
    labourersEl.addEventListener("click", async (event) => {
      const editButton = event.target.closest("[data-labourer-edit]");
      const deleteBtn = event.target.closest("[data-labourer-delete]");
      if (editButton) {
        loadLabourerIntoForm(editButton.getAttribute("data-labourer-edit"));
        return;
      }
      if (deleteBtn) {
        const targetPhone = String(deleteBtn.getAttribute("data-labourer-delete") || "").trim();
        if (!targetPhone) return;
        const item = labourersCache.find((row) => String(row.phoneE164 || row.id || "").trim() === targetPhone);
        const label = labourerLabelClient(item) || targetPhone;
        const confirmed = window.confirm(
          `Delete ${label} from Labour? This removes their labourer profile, but keeps past entries and reports.`
        );
        if (!confirmed) return;
        try {
          deleteBtn.disabled = true;
          if (labourerResult) {
            labourerResult.textContent = `Deleting ${label}...`;
            labourerResult.className = "project-manager-result muted small";
          }
          await callDashboardFunction("deleteLabourerCallable", { phoneE164: targetPhone });
          if (String(phoneInput.value || "").trim() === targetPhone) {
            clearLabourerForm();
          }
          if (labourerResult) {
            labourerResult.textContent = `Deleted ${label}.`;
            labourerResult.className = "project-manager-result ok";
          }
        } catch (err) {
          if (labourerResult) {
            labourerResult.textContent = `Failed: ${formatUiError(err)}`;
            labourerResult.className = "project-manager-result err";
          }
        } finally {
          deleteBtn.disabled = false;
        }
      }
    });
    labourersEl.dataset.labourBinding = "true";
  }

  saveButton.addEventListener("click", async () => {
    const phoneE164 = String(phoneInput.value || "").trim();
    const name = String(nameInput.value || "").trim();
    if (!phoneE164) {
      if (labourerResult) {
        labourerResult.textContent = "Enter a phone number.";
        labourerResult.className = "project-manager-result err";
      }
      return;
    }
    if (!name) {
      if (labourerResult) {
        labourerResult.textContent = "Enter a name.";
        labourerResult.className = "project-manager-result err";
      }
      return;
    }

    saveButton.disabled = true;
    if (labourerResult) {
      labourerResult.textContent = "Saving labourer...";
      labourerResult.className = "project-manager-result muted small";
    }
    try {
      const payload = {
        phoneE164,
        name,
        projectSlugs: String(projectsInput.value || "")
          .split(",")
          .map((value) => normalizeProjectSlugClient(value))
          .filter(Boolean),
        active: !!activeInput.checked,
        siteLogisticsIds: String(document.getElementById("labourerSiteLogistics")?.value || "")
          .split(",")
          .map((value) => value.trim())
          .filter(Boolean),
      };
      const data = await callDashboardFunction("upsertLabourerCallable", payload);
      if (labourerResult) {
        labourerResult.textContent = `Saved ${data.name || data.phoneE164}.`;
        labourerResult.className = "project-manager-result ok";
      }
      clearLabourerForm();
    } catch (err) {
      if (labourerResult) {
        labourerResult.textContent = `Failed: ${formatUiError(err)}`;
        labourerResult.className = "project-manager-result err";
      }
    } finally {
      saveButton.disabled = false;
    }
  });

  deleteButton.addEventListener("click", async () => {
    const phoneE164 = String(phoneInput.value || "").trim();
    if (!phoneE164) {
      if (labourerResult) {
        labourerResult.textContent = "Enter a labourer phone to delete.";
        labourerResult.className = "project-manager-result err";
      }
      return;
    }
    const item = labourersCache.find((row) => String(row.phoneE164 || row.id || "").trim() === phoneE164);
    const label = labourerLabelClient(item) || phoneE164;
    const confirmed = window.confirm(
      `Delete ${label} from Labour? This removes their labourer profile, but keeps past entries and reports.`
    );
    if (!confirmed) return;
    deleteButton.disabled = true;
    if (labourerResult) {
      labourerResult.textContent = `Deleting ${label}...`;
      labourerResult.className = "project-manager-result muted small";
    }
    try {
      await callDashboardFunction("deleteLabourerCallable", { phoneE164 });
      clearLabourerForm();
      if (labourerResult) {
        labourerResult.textContent = `Deleted ${label}.`;
        labourerResult.className = "project-manager-result ok";
      }
    } catch (err) {
      if (labourerResult) {
        labourerResult.textContent = `Failed: ${formatUiError(err)}`;
        labourerResult.className = "project-manager-result err";
      }
    } finally {
      deleteButton.disabled = false;
    }
  });

  if (labourReportTodayBtn) {
    labourReportTodayBtn.addEventListener("click", () => {
      setLabourReportRange("today");
    });
  }
  if (labourReportWeekBtn) {
    labourReportWeekBtn.addEventListener("click", () => {
      setLabourReportRange("week");
    });
  }
  if (labourReportPayBtn) {
    labourReportPayBtn.addEventListener("click", () => {
      setLabourReportRange("pay");
    });
  }

  labourReportGenerateBtn.addEventListener("click", async () => {
    const startKey = String(labourReportStartInput?.value || "").trim();
    const endKey = String(labourReportEndInput?.value || "").trim();
    const reportTitle = String(labourReportTitleInput?.value || "").trim() || "Labour Hours Report";
    const labourerPhone = String(labourReportPhoneSelect?.value || "").trim();
    const projectSlug = normalizeProjectSlugClient(String(labourReportProjectInput?.value || "").trim());
    const token = String(labourReportTokenInput?.value || "").trim();
    const normalizedStart = startKey || startOfWeekDateKeyClient(todayDateKeyEastern());
    const normalizedEnd = endKey || todayDateKeyEastern();
    if (startKey && endKey && startKey > endKey) {
      labourReportResult.textContent = "Start date must be before end date.";
      labourReportResult.className = "daily-pdf-result err";
      return;
    }

    labourReportGenerateBtn.disabled = true;
    labourReportResult.textContent = "Generating labour report...";
    labourReportResult.className = "daily-pdf-result muted small";

    try {
      const payload = {
        startKey: normalizedStart,
        endKey: normalizedEnd,
        reportTitle,
      };
      if (labourerPhone) payload.labourerPhone = labourerPhone;
      if (projectSlug) payload.projectSlug = projectSlug;
      if (token) payload.token = token;
      const data = await callDashboardFunction("generateLabourReportCallable", payload);
      const lines = [`Labour report created for ${payload.startKey} to ${payload.endKey}.`];
      lines.push(`Entries: ${Number(data.totalEntries) || 0}`);
      lines.push(`Hours: ${formatHoursClient(Number(data.totalHours) || 0)}h`);
      if ((Number(data.totalEntries) || 0) < 1) {
        lines.push("No labour entries matched this filter. Check the date range, labourer, and project.");
      }
      if (Array.isArray(data.paidPeriodTotals) && data.paidPeriodTotals.length) {
        lines.push("Paid periods:");
        for (const period of data.paidPeriodTotals) {
          const start = String(period?.periodStartKey || "-");
          const end = String(period?.periodEndKey || "-");
          const total = formatHoursClient(Number(period?.totalHours) || 0);
          const reg = formatHoursClient(Number(period?.regularHours) || 0);
          const ot = formatHoursClient(Number(period?.overtimeHours) || 0);
          const dbl = formatHoursClient(Number(period?.doubleTimeHours) || 0);
          lines.push(`${start} to ${end}: ${total}h (Straight ${reg}h · 1.5x ${ot}h · 2x ${dbl}h)`);
        }
      }
      if (data.downloadURL) lines.push(`Download: ${data.downloadURL}`);
      if (data.downloadUrlError) lines.push(`Signed URL failed: ${data.downloadUrlError}`);
      if (!data.downloadURL && data.storagePath) lines.push(`Storage path: ${data.storagePath}`);
      lines.push(`Report id: ${data.reportId || "-"}`);
      labourReportResult.textContent = lines.join("\n");
      labourReportResult.className = "daily-pdf-result ok";
    } catch (err) {
      labourReportResult.textContent = `Failed: ${formatUiError(err)}`;
      labourReportResult.className = "daily-pdf-result err";
    } finally {
      labourReportGenerateBtn.disabled = false;
    }
  });
}

function initProjectNotesRequestForm() {
  const reportSelect = document.getElementById("projectNotesReportSelect");
  const proposedEl = document.getElementById("projectNotesProposed");
  const commentEl = document.getElementById("projectNotesComment");
  const submitBtn = document.getElementById("projectNotesSubmitBtn");
  const result = document.getElementById("projectNotesRequestResult");
  if (!reportSelect || !proposedEl || !submitBtn || !result) return;

  reportSelect.addEventListener("change", () => renderProjectNotesRequestForm());

  submitBtn.addEventListener("click", async () => {
    const report = dailyReportsCache.find((item) => item.id === reportSelect.value);
    if (!report || !report.projectId) {
      result.textContent = "Select a project report first.";
      result.className = "project-manager-result err";
      return;
    }
    const proposedNotes = String(proposedEl.value || "").trim();
    if (!proposedNotes) {
      result.textContent = "Enter the proposed project notes.";
      result.className = "project-manager-result err";
      return;
    }

    submitBtn.disabled = true;
    result.textContent = "Submitting note update request...";
    result.className = "project-manager-result muted small";
    try {
      const payload = {
        reportId: report.id,
        projectSlug: report.projectId,
        proposedNotes,
        comment: commentEl ? String(commentEl.value || "").trim() : "",
      };
      const data = await callDashboardFunction("createProjectNoteEditRequestCallable", payload);
      result.textContent = `Request ${data.requestId} submitted for approval.`;
      result.className = "project-manager-result ok";
      proposedEl.value = "";
      if (commentEl) commentEl.value = "";
      window.location.hash = "approvals";
    } catch (err) {
      result.textContent = `Failed: ${formatUiError(err)}`;
      result.className = "project-manager-result err";
    } finally {
      submitBtn.disabled = false;
    }
  });
}

function initApprovals() {
  if (!projectNoteEditRequestsEl) return;
  projectNoteEditRequestsEl.addEventListener("click", async (event) => {
    const approveButton = event.target.closest("[data-approve-request]");
    const rejectButton = event.target.closest("[data-reject-request]");
    const requestId = approveButton
      ? approveButton.getAttribute("data-approve-request")
      : rejectButton
        ? rejectButton.getAttribute("data-reject-request")
        : "";
    if (!requestId) return;

    const decision = approveButton ? "approve" : "reject";
    const reviewerComment =
      window.prompt(
        decision === "approve" ? "Optional approval comment:" : "Reason for rejection:",
        ""
      ) || "";
    try {
      await callDashboardFunction("reviewProjectNoteEditRequestCallable", {
        requestId,
        decision,
        reviewerComment,
      });
    } catch (err) {
      window.alert(`Failed: ${formatUiError(err)}`);
    }
  });
}

function initHomeTodos() {
  if (!homeTodosEl) return;
  const createTextInput = document.getElementById("todoCreateText");
  const createPriorityInput = document.getElementById("todoCreatePriority");
  const createDueByInput = document.getElementById("todoCreateDueBy");
  const createLabelsInput = document.getElementById("todoCreateLabels");
  const createTagsInput = document.getElementById("todoCreateTags");
  const createReminderInput = document.getElementById("todoCreateReminderAt");
  const createReminderAddBtn = document.getElementById("todoCreateReminderAddBtn");
  const createBtn = document.getElementById("todoCreateBtn");
  const createResult = document.getElementById("todoCreateResult");
  const searchInput = document.getElementById("todoSearchInput");
  const searchHints = document.getElementById("todoSearchHints");
  const createReminderList = document.getElementById("todoCreateReminders");
  const newLabelInput = document.getElementById("todoNewLabelInput");
  const newLabelBtn = document.getElementById("todoNewLabelBtn");
  const labelResult = document.getElementById("todoLabelResult");
  const newTagInput = document.getElementById("todoNewTagInput");
  const newTagBtn = document.getElementById("todoNewTagBtn");
  const tagResult = document.getElementById("todoTagResult");
  const labelsCatalog = document.getElementById("todoLabelsCatalog");
  const tagsCatalog = document.getElementById("todoTagsCatalog");
  const todoReportTokenInput = document.getElementById("todoReportToken");
  const todoReportPdfBtn = document.getElementById("todoReportPdfBtn");
  const todoReportExcelBtn = document.getElementById("todoReportExcelBtn");
  const todoReportResult = document.getElementById("todoReportResult");

  const createTaxonomyValue = async (kind, input, button, resultEl) => {
    const values = normalizeTodoTokenListClient(String(input?.value || ""));
    const value = values[0] || "";
    if (!value) {
      if (resultEl) {
        resultEl.textContent = `Enter a ${kind} first.`;
        resultEl.className = "project-manager-result err";
      }
      return;
    }
    if (button) button.disabled = true;
    if (resultEl) {
      resultEl.textContent = `Saving ${kind}...`;
      resultEl.className = "project-manager-result muted small";
    }
    try {
      await callDashboardFunction("upsertTodoTaxonomyCallable", {
        projectSlug: "home",
        kind,
        value,
      });
      if (input) input.value = "";
      if (resultEl) {
        resultEl.textContent = `${kind === "tag" ? "Tag" : "Label"} saved.`;
        resultEl.className = "project-manager-result ok";
      }
    } catch (err) {
      if (resultEl) {
        resultEl.textContent = `Failed: ${formatUiError(err)}`;
        resultEl.className = "project-manager-result err";
      }
    } finally {
      if (button) button.disabled = false;
    }
  };

  if (newLabelBtn && newLabelInput) {
    newLabelBtn.addEventListener("click", () => {
      void createTaxonomyValue("label", newLabelInput, newLabelBtn, labelResult);
    });
    newLabelInput.addEventListener("keydown", (event) => {
      if (event.key !== "Enter") return;
      event.preventDefault();
      void createTaxonomyValue("label", newLabelInput, newLabelBtn, labelResult);
    });
  }

  if (newTagBtn && newTagInput) {
    newTagBtn.addEventListener("click", () => {
      void createTaxonomyValue("tag", newTagInput, newTagBtn, tagResult);
    });
    newTagInput.addEventListener("keydown", (event) => {
      if (event.key !== "Enter") return;
      event.preventDefault();
      void createTaxonomyValue("tag", newTagInput, newTagBtn, tagResult);
    });
  }

  if (searchInput) {
    searchInput.addEventListener("input", () => {
      homeTodoSearchQuery = String(searchInput.value || "").trim();
      renderHomeTodos();
    });
  }
  if (searchHints && searchInput) {
    searchHints.addEventListener("click", (event) => {
      const chip = event.target.closest("[data-todo-search-chip]");
      if (!chip) return;
      homeTodoSearchQuery = String(chip.getAttribute("data-todo-search-chip") || "").trim();
      searchInput.value = homeTodoSearchQuery;
      renderHomeTodos();
    });
  }
  const bindCatalogClicks = (el, kind) => {
    if (!el) return;
    el.addEventListener("click", async (event) => {
      const searchChip = event.target.closest("[data-todo-search-chip]");
      if (searchChip && searchInput) {
        homeTodoSearchQuery = String(searchChip.getAttribute("data-todo-search-chip") || "").trim();
        searchInput.value = homeTodoSearchQuery;
        renderHomeTodos();
        return;
      }
      const removeButton = event.target.closest(
        kind === "tag" ? "[data-todo-tag-remove]" : "[data-todo-label-remove]"
      );
      if (!removeButton) return;
      const value = String(
        removeButton.getAttribute(kind === "tag" ? "data-todo-tag-remove" : "data-todo-label-remove") || ""
      ).trim();
      if (!value) return;
      const confirmed = window.confirm(
        `Delete ${kind} "${value}" from all todos and sub-todos?`
      );
      if (!confirmed) return;
      removeButton.disabled = true;
      try {
        await removeTodoTaxonomyValue(kind, value);
        if (kind === "tag" && tagResult) {
          tagResult.textContent = `Tag "${value}" deleted.`;
          tagResult.className = "project-manager-result ok";
        }
        if (kind === "label" && labelResult) {
          labelResult.textContent = `Label "${value}" deleted.`;
          labelResult.className = "project-manager-result ok";
        }
      } catch (err) {
        window.alert(`Failed: ${formatUiError(err)}`);
      } finally {
        removeButton.disabled = false;
      }
    });
  };
  bindCatalogClicks(labelsCatalog, "label");
  bindCatalogClicks(tagsCatalog, "tag");
  if (createReminderList) {
    createReminderList.addEventListener("click", (event) => {
      const removeButton = event.target.closest("[data-create-todo-reminder-remove]");
      if (!removeButton) return;
      const value = String(removeButton.getAttribute("data-create-todo-reminder-remove") || "").trim();
      pendingNewTodoReminders = pendingNewTodoReminders.filter((item) => item !== value);
      renderNewTodoReminderList();
    });
  }

  if (createReminderAddBtn && createReminderInput) {
    createReminderAddBtn.addEventListener("click", () => {
      const value = String(createReminderInput.value || "").trim();
      if (!value) return;
      const iso = new Date(value).toISOString();
      if (!pendingNewTodoReminders.includes(iso)) pendingNewTodoReminders.push(iso);
      pendingNewTodoReminders.sort();
      createReminderInput.value = "";
      renderNewTodoReminderList();
    });
  }

  if (createBtn && createTextInput) {
    createBtn.addEventListener("click", async () => {
      const taskText = String(createTextInput.value || "").trim();
      if (!taskText) {
        if (createResult) {
          createResult.textContent = "Enter a todo first.";
          createResult.className = "project-manager-result err";
        }
        return;
      }
      createBtn.disabled = true;
      if (createResult) {
        createResult.textContent = "Creating todo...";
        createResult.className = "project-manager-result muted small";
      }
      try {
        await callDashboardFunction("createProjectTodoCallable", {
          projectSlug: "home",
          taskText,
          priority: String(createPriorityInput?.value || "").trim() || null,
          dueBy: String(createDueByInput?.value || "").trim() || null,
          labels: String(createLabelsInput?.value || ""),
          tags: String(createTagsInput?.value || ""),
          reminders: pendingNewTodoReminders,
        });
        createTextInput.value = "";
        if (createPriorityInput) createPriorityInput.value = "";
        if (createDueByInput) createDueByInput.value = "";
        if (createLabelsInput) createLabelsInput.value = "";
        if (createTagsInput) createTagsInput.value = "";
        pendingNewTodoReminders = [];
        renderNewTodoReminderList();
        if (createResult) {
          createResult.textContent = "Todo created.";
          createResult.className = "project-manager-result ok";
        }
      } catch (err) {
        if (createResult) {
          createResult.textContent = `Failed: ${formatUiError(err)}`;
          createResult.className = "project-manager-result err";
        }
      } finally {
        createBtn.disabled = false;
      }
    });
    renderNewTodoReminderList();
  }

  const runTodoReport = async (format, button) => {
    if (!todoReportResult) return;
    button.disabled = true;
    if (todoReportPdfBtn && todoReportPdfBtn !== button) todoReportPdfBtn.disabled = true;
    if (todoReportExcelBtn && todoReportExcelBtn !== button) todoReportExcelBtn.disabled = true;
    todoReportResult.textContent = `Generating todo ${format === "pdf" ? "PDF" : "Excel"} report...`;
    todoReportResult.className = "project-manager-result muted small";
    try {
      const payload = {
        projectSlug: "home",
        format,
        reportTitle: "Home Todo Report",
      };
      const token = String(todoReportTokenInput?.value || "").trim();
      if (token) payload.token = token;
      const data = await callDashboardFunction("generateTodoReportCallable", payload);
      const lines = [
        `Todo ${data.format === "pdf" ? "PDF" : "Excel"} report created.`,
        `Todos: ${Number(data.totalTodos) || 0}`,
        `Open: ${Number(data.openTodos) || 0} · In progress: ${Number(data.inProgressTodos) || 0} · Completed: ${Number(data.completedTodos) || 0}`,
        `Sub-tasks: ${Number(data.totalSubTodos) || 0} · Comments: ${Number(data.totalComments) || 0}`,
      ];
      if (data.downloadURL) lines.push(`Download: ${data.downloadURL}`);
      if (!data.downloadURL && data.storagePath) lines.push(`Storage path: ${data.storagePath}`);
      todoReportResult.textContent = lines.join("\n");
      todoReportResult.className = "project-manager-result ok";
    } catch (err) {
      todoReportResult.textContent = `Failed: ${formatUiError(err)}`;
      todoReportResult.className = "project-manager-result err";
    } finally {
      if (todoReportPdfBtn) todoReportPdfBtn.disabled = false;
      if (todoReportExcelBtn) todoReportExcelBtn.disabled = false;
    }
  };

  if (todoReportPdfBtn) {
    todoReportPdfBtn.addEventListener("click", () => {
      void runTodoReport("pdf", todoReportPdfBtn);
    });
  }
  if (todoReportExcelBtn) {
    todoReportExcelBtn.addEventListener("click", () => {
      void runTodoReport("excel", todoReportExcelBtn);
    });
  }

  homeTodosEl.addEventListener("change", async (event) => {
    const todoStatusSelect = event.target.closest("[data-home-todo-status]");
    const todoPrioritySelect = event.target.closest("[data-home-todo-priority]");
    const todoRecurrenceSelect = event.target.closest("[data-home-todo-recurrence]");
    const todoRecurrenceCustomInput = event.target.closest("[data-home-todo-recurrence-custom]");
    const subTodoStatusSelect = event.target.closest("[data-home-subtodo-status]");
    const subTodoPrioritySelect = event.target.closest("[data-home-subtodo-priority]");
    const subTodoRecurrenceSelect = event.target.closest("[data-home-subtodo-recurrence]");
    const subTodoRecurrenceCustomInput = event.target.closest("[data-home-subtodo-recurrence-custom]");
    const todoDueInput = event.target.closest("[data-home-todo-dueby]");
    const todoStartedInput = event.target.closest("[data-home-todo-startedat]");
    const todoFinishedInput = event.target.closest("[data-home-todo-finishedat]");
    const todoLabelsInput = event.target.closest("[data-home-todo-labels]");
    const todoTagsInput = event.target.closest("[data-home-todo-tags]");
    const todoDependenciesInput = event.target.closest("[data-home-todo-dependencies]");
    const subTodoDueInput = event.target.closest("[data-home-subtodo-dueby]");
    const subTodoStartedInput = event.target.closest("[data-home-subtodo-startedat]");
    const subTodoFinishedInput = event.target.closest("[data-home-subtodo-finishedat]");
    const subTodoLabelsInput = event.target.closest("[data-home-subtodo-labels]");
    const subTodoTagsInput = event.target.closest("[data-home-subtodo-tags]");
    const subTodoDependenciesInput = event.target.closest("[data-home-subtodo-dependencies]");
    if (
      !todoStatusSelect &&
      !todoPrioritySelect &&
      !todoRecurrenceSelect &&
      !todoRecurrenceCustomInput &&
      !subTodoStatusSelect &&
      !subTodoPrioritySelect &&
      !subTodoRecurrenceSelect &&
      !subTodoRecurrenceCustomInput &&
      !todoDueInput &&
      !todoStartedInput &&
      !todoFinishedInput &&
      !todoLabelsInput &&
      !todoTagsInput &&
      !todoDependenciesInput &&
      !subTodoDueInput &&
      !subTodoStartedInput &&
      !subTodoFinishedInput &&
      !subTodoLabelsInput &&
      !subTodoTagsInput &&
      !subTodoDependenciesInput
    ) return;

    const todoId = todoStatusSelect
      ? String(todoStatusSelect.getAttribute("data-home-todo-status") || "").trim()
      : todoPrioritySelect
        ? String(todoPrioritySelect.getAttribute("data-home-todo-priority") || "").trim()
        : todoRecurrenceSelect
          ? String(todoRecurrenceSelect.getAttribute("data-home-todo-recurrence") || "").trim()
          : todoRecurrenceCustomInput
            ? String(todoRecurrenceCustomInput.getAttribute("data-home-todo-recurrence-custom") || "").trim()
      : subTodoStatusSelect
        ? String(subTodoStatusSelect.getAttribute("data-home-subtodo-status") || "").trim()
        : subTodoPrioritySelect
          ? String(subTodoPrioritySelect.getAttribute("data-home-subtodo-priority") || "").trim()
          : subTodoRecurrenceSelect
            ? String(subTodoRecurrenceSelect.getAttribute("data-home-subtodo-recurrence") || "").trim()
            : subTodoRecurrenceCustomInput
              ? String(subTodoRecurrenceCustomInput.getAttribute("data-home-subtodo-recurrence-custom") || "").trim()
        : todoDueInput
          ? String(todoDueInput.getAttribute("data-home-todo-dueby") || "").trim()
          : todoStartedInput
            ? String(todoStartedInput.getAttribute("data-home-todo-startedat") || "").trim()
            : todoFinishedInput
              ? String(todoFinishedInput.getAttribute("data-home-todo-finishedat") || "").trim()
              : todoLabelsInput
                ? String(todoLabelsInput.getAttribute("data-home-todo-labels") || "").trim()
                : todoTagsInput
                  ? String(todoTagsInput.getAttribute("data-home-todo-tags") || "").trim()
                  : todoDependenciesInput
                    ? String(todoDependenciesInput.getAttribute("data-home-todo-dependencies") || "").trim()
              : subTodoDueInput
                ? String(subTodoDueInput.getAttribute("data-home-subtodo-dueby") || "").trim()
                : subTodoStartedInput
                  ? String(subTodoStartedInput.getAttribute("data-home-subtodo-startedat") || "").trim()
                  : subTodoFinishedInput
                    ? String(subTodoFinishedInput.getAttribute("data-home-subtodo-finishedat") || "").trim()
                    : subTodoLabelsInput
                      ? String(subTodoLabelsInput.getAttribute("data-home-subtodo-labels") || "").trim()
                      : subTodoTagsInput
                        ? String(subTodoTagsInput.getAttribute("data-home-subtodo-tags") || "").trim()
                        : String(subTodoDependenciesInput.getAttribute("data-home-subtodo-dependencies") || "").trim();
    const subTodoId = subTodoStatusSelect
      ? String(subTodoStatusSelect.getAttribute("data-subtodo-id") || "").trim()
      : subTodoPrioritySelect
        ? String(subTodoPrioritySelect.getAttribute("data-subtodo-id") || "").trim()
        : subTodoRecurrenceSelect
          ? String(subTodoRecurrenceSelect.getAttribute("data-subtodo-id") || "").trim()
          : subTodoRecurrenceCustomInput
            ? String(subTodoRecurrenceCustomInput.getAttribute("data-subtodo-id") || "").trim()
      : subTodoDueInput
        ? String(subTodoDueInput.getAttribute("data-subtodo-id") || "").trim()
        : subTodoStartedInput
          ? String(subTodoStartedInput.getAttribute("data-subtodo-id") || "").trim()
          : subTodoFinishedInput
            ? String(subTodoFinishedInput.getAttribute("data-subtodo-id") || "").trim()
            : subTodoLabelsInput
              ? String(subTodoLabelsInput.getAttribute("data-subtodo-id") || "").trim()
              : subTodoTagsInput
                ? String(subTodoTagsInput.getAttribute("data-subtodo-id") || "").trim()
                : subTodoDependenciesInput
                  ? String(subTodoDependenciesInput.getAttribute("data-subtodo-id") || "").trim()
            : "";
    if (!todoId) return;

    const payload = { todoId };
    if (subTodoId) payload.subTodoId = subTodoId;
    if (todoStatusSelect || subTodoStatusSelect) payload.status = String(event.target.value || "").trim().toLowerCase();
    if (todoPrioritySelect || subTodoPrioritySelect) payload.priority = String(event.target.value || "").trim().toLowerCase() || null;
    if (todoRecurrenceSelect || subTodoRecurrenceSelect || todoRecurrenceCustomInput || subTodoRecurrenceCustomInput) {
      const selector = todoRecurrenceSelect || subTodoRecurrenceSelect;
      const isSubTodo = Boolean(subTodoRecurrenceSelect || subTodoRecurrenceCustomInput);
      const customInput = isSubTodo
        ? homeTodosEl.querySelector(
            `[data-home-subtodo-recurrence-custom="${CSS.escape(todoId)}"][data-subtodo-id="${CSS.escape(subTodoId)}"]`
          )
        : homeTodosEl.querySelector(`[data-home-todo-recurrence-custom="${CSS.escape(todoId)}"]`);
      payload.recurrence = {
        mode: String(
          (selector
            ? selector.value
            : isSubTodo
              ? homeTodosEl.querySelector(
                  `[data-home-subtodo-recurrence="${CSS.escape(todoId)}"][data-subtodo-id="${CSS.escape(subTodoId)}"]`
                )?.value
              : homeTodosEl.querySelector(`[data-home-todo-recurrence="${CSS.escape(todoId)}"]`)?.value) || ""
        ).trim().toLowerCase() || "none",
        customText: String(customInput?.value || "").trim(),
      };
    }
    if (todoDueInput || subTodoDueInput) payload.dueBy = String(event.target.value || "").trim() || null;
    if (todoStartedInput || subTodoStartedInput) payload.startedAt = String(event.target.value || "").trim() || null;
    if (todoFinishedInput || subTodoFinishedInput) payload.finishedAt = String(event.target.value || "").trim() || null;
    if (todoLabelsInput || subTodoLabelsInput) payload.labels = String(event.target.value || "");
    if (todoTagsInput || subTodoTagsInput) payload.tags = String(event.target.value || "");
    if (todoDependenciesInput || subTodoDependenciesInput) payload.dependencies = String(event.target.value || "");

    event.target.disabled = true;
    try {
      await callDashboardFunction("updateProjectTodoCallable", payload);
    } catch (err) {
      window.alert(`Failed: ${formatUiError(err)}`);
    } finally {
      event.target.disabled = false;
    }
  });

  homeTodosEl.addEventListener("click", async (event) => {
    const toggleTodoButton = event.target.closest("[data-toggle-home-todo]");
    if (toggleTodoButton) {
      const todoId = String(toggleTodoButton.getAttribute("data-toggle-home-todo") || "").trim();
      if (!todoId) return;
      if (expandedHomeTodoIds.has(todoId)) expandedHomeTodoIds.delete(todoId);
      else expandedHomeTodoIds.add(todoId);
      renderHomeTodos();
      return;
    }
    const toggleSubTodoButton = event.target.closest("[data-toggle-home-subtodo]");
    if (toggleSubTodoButton) {
      const todoId = String(toggleSubTodoButton.getAttribute("data-toggle-home-subtodo") || "").trim();
      const subTodoId = String(toggleSubTodoButton.getAttribute("data-subtodo-id") || "").trim();
      const key = homeSubTodoKey(todoId, subTodoId);
      if (!todoId || !subTodoId) return;
      if (expandedHomeSubTodoKeys.has(key)) expandedHomeSubTodoKeys.delete(key);
      else expandedHomeSubTodoKeys.add(key);
      renderHomeTodos();
      return;
    }
    const toggleReplyButton = event.target.closest("[data-todo-comment-reply-toggle]");
    if (toggleReplyButton) {
      const todoId = String(toggleReplyButton.getAttribute("data-todo-comment-reply-toggle") || "").trim();
      const commentId = String(toggleReplyButton.getAttribute("data-comment-id") || "").trim();
      const subTodoId = String(toggleReplyButton.getAttribute("data-subtodo-id") || "").trim();
      const replyKey = todoCommentReplyKey(todoId, commentId, subTodoId);
      if (!todoId || !commentId) return;
      if (activeTodoReplyComposerKeys.has(replyKey)) activeTodoReplyComposerKeys.delete(replyKey);
      else activeTodoReplyComposerKeys.add(replyKey);
      renderHomeTodos();
      return;
    }
    const reminderAddButton = event.target.closest("[data-home-todo-reminder-add], [data-home-subtodo-reminder-add]");
    const reminderRemoveButton = event.target.closest("[data-home-todo-reminder-remove], [data-home-subtodo-reminder-remove]");
    if (reminderAddButton || reminderRemoveButton) {
      const isSubTodo = reminderAddButton
        ? reminderAddButton.hasAttribute("data-home-subtodo-reminder-add")
        : reminderRemoveButton.hasAttribute("data-home-subtodo-reminder-remove");
      const todoId = String(
        reminderAddButton
          ? reminderAddButton.getAttribute(isSubTodo ? "data-home-subtodo-reminder-add" : "data-home-todo-reminder-add")
          : reminderRemoveButton.getAttribute(isSubTodo ? "data-home-subtodo-reminder-remove" : "data-home-todo-reminder-remove") || ""
      ).trim();
      const subTodoId = String(
        (reminderAddButton || reminderRemoveButton).getAttribute("data-subtodo-id") || ""
      ).trim();
      const todo = homeTodosCache.find((item) => String(item.id || "").trim() === todoId);
      if (!todoId || !todo) return;
      const currentReminders = isSubTodo
        ? (Array.isArray(todo.subTodos)
            ? (todo.subTodos.find((item) => String(item?.id || "").trim() === subTodoId)?.reminders || [])
            : [])
        : (Array.isArray(todo.reminders) ? todo.reminders : []);
      let nextReminders = Array.isArray(currentReminders) ? [...currentReminders] : [];
      if (reminderAddButton) {
        const input = isSubTodo
          ? homeTodosEl.querySelector(
              `[data-home-subtodo-reminder-input="${CSS.escape(todoId)}"][data-subtodo-id="${CSS.escape(subTodoId)}"]`
            )
          : homeTodosEl.querySelector(`[data-home-todo-reminder-input="${CSS.escape(todoId)}"]`);
        const value = String(input?.value || "").trim();
        if (!value) {
          window.alert("Choose a reminder date and time first.");
          return;
        }
        const iso = new Date(value).toISOString();
        if (!nextReminders.includes(iso)) nextReminders.push(iso);
        nextReminders.sort();
      } else if (reminderRemoveButton) {
        const value = String(reminderRemoveButton.getAttribute("data-reminder-value") || "").trim();
        nextReminders = nextReminders.filter((item) => String(item || "").trim() !== value);
      }
      const payload = { todoId, reminders: nextReminders };
      if (isSubTodo && subTodoId) payload.subTodoId = subTodoId;
      try {
        await callDashboardFunction("updateProjectTodoCallable", payload);
      } catch (err) {
        window.alert(`Failed: ${formatUiError(err)}`);
      }
      return;
    }
    const addButton = event.target.closest("[data-home-subtodo-add]");
    const addTodoCommentButton = event.target.closest("[data-home-todo-comment-add]");
    const addSubTodoCommentButton = event.target.closest("[data-home-subtodo-comment-add]");
    const addReplyCommentButton = event.target.closest("[data-home-comment-reply-add]");
    if (addButton) {
      const todoId = String(addButton.getAttribute("data-home-subtodo-add") || "").trim();
      if (!todoId) return;
      const input = homeTodosEl.querySelector(`[data-home-subtodo-input="${CSS.escape(todoId)}"]`);
      const dueByInput = homeTodosEl.querySelector(`[data-home-subtodo-dueby-input="${CSS.escape(todoId)}"]`);
      const text = String(input?.value || "").trim();
      if (!text) {
        window.alert("Enter a sub-todo first.");
        return;
      }
      const dueBy = String(dueByInput?.value || "").trim();
      addButton.disabled = true;
      if (input) input.disabled = true;
      if (dueByInput) dueByInput.disabled = true;
      try {
        const payload = { todoId, text };
        if (dueBy) payload.dueBy = dueBy;
        await callDashboardFunction("addProjectSubTodoCallable", payload);
        if (input) input.value = "";
        if (dueByInput) dueByInput.value = "";
      } catch (err) {
        window.alert(`Failed: ${formatUiError(err)}`);
      } finally {
        addButton.disabled = false;
        if (input) input.disabled = false;
        if (dueByInput) dueByInput.disabled = false;
      }
      return;
    }
    if (addTodoCommentButton || addSubTodoCommentButton || addReplyCommentButton) {
      const isReply = Boolean(addReplyCommentButton);
      const todoId = addTodoCommentButton
        ? String(addTodoCommentButton.getAttribute("data-home-todo-comment-add") || "").trim()
        : addSubTodoCommentButton
          ? String(addSubTodoCommentButton.getAttribute("data-home-subtodo-comment-add") || "").trim()
          : String(addReplyCommentButton.getAttribute("data-home-comment-reply-add") || "").trim();
      const subTodoId = addSubTodoCommentButton
        ? String(addSubTodoCommentButton.getAttribute("data-subtodo-id") || "").trim()
        : String(addReplyCommentButton?.getAttribute("data-subtodo-id") || "").trim();
      const parentCommentId = isReply
        ? String(addReplyCommentButton.getAttribute("data-comment-id") || "").trim()
        : "";
      if (!todoId) return;
      const input = isReply
        ? homeTodosEl.querySelector(
            `[data-home-comment-reply-input="${CSS.escape(todoId)}"][data-comment-id="${CSS.escape(parentCommentId)}"]${
              subTodoId ? `[data-subtodo-id="${CSS.escape(subTodoId)}"]` : ""
            }`
          )
        : addTodoCommentButton
        ? homeTodosEl.querySelector(`[data-home-todo-comment-input="${CSS.escape(todoId)}"]`)
        : homeTodosEl.querySelector(
            `[data-home-subtodo-comment-input="${CSS.escape(todoId)}"][data-subtodo-id="${CSS.escape(subTodoId)}"]`
          );
      const text = String(input?.value || "").trim();
      if (!text) {
        window.alert("Enter a comment first.");
        return;
      }
      const button = addTodoCommentButton || addSubTodoCommentButton || addReplyCommentButton;
      button.disabled = true;
      if (input) input.disabled = true;
      try {
        const payload = { todoId, text };
        if (subTodoId) payload.subTodoId = subTodoId;
        if (parentCommentId) payload.parentCommentId = parentCommentId;
        await callDashboardFunction("addProjectTodoCommentCallable", payload);
        if (input) input.value = "";
        if (parentCommentId) {
          activeTodoReplyComposerKeys.delete(todoCommentReplyKey(todoId, parentCommentId, subTodoId));
          renderHomeTodos();
        }
      } catch (err) {
        window.alert(`Failed: ${formatUiError(err)}`);
      } finally {
        button.disabled = false;
        if (input) input.disabled = false;
      }
    }
  });
}

function initAssistantComposer() {
  const phoneSelect = document.getElementById("assistantComposerPhone");
  const schedulePhoneSelect = document.getElementById("assistantSchedulePhone");
  const bodyInput = document.getElementById("assistantComposerBody");
  const photoInput = document.getElementById("assistantComposerPhotos");
  const audioInput = document.getElementById("assistantComposerAudio");
  const transcribeButton = document.getElementById("assistantComposerTranscribeBtn");
  const scheduleFileInput = document.getElementById("assistantScheduleFile");
  const scheduleStartInput = document.getElementById("assistantScheduleStart");
  const scheduleEndInput = document.getElementById("assistantScheduleEnd");
  const scheduleCompanyInput = document.getElementById("assistantScheduleCompany");
  const scheduleProjectInput = document.getElementById("assistantScheduleProject");
  const scheduleParseButton = document.getElementById("assistantScheduleParseBtn");
  const scheduleCreateReportButton = document.getElementById("assistantScheduleCreateReportBtn");
  const scheduleCreateCloseoutButton = document.getElementById("assistantScheduleCreateCloseoutBtn");
  const scheduleResult = document.getElementById("assistantScheduleResult");
  const scheduleSummary = document.getElementById("assistantScheduleSummary");
  const composerTokenInput = document.getElementById("assistantComposerToken");
  const scheduleTokenInput = document.getElementById("assistantScheduleToken");
  const sendButton = document.getElementById("assistantComposerSendBtn");
  const result = document.getElementById("assistantComposerResult");
  if (!phoneSelect || !bodyInput || !sendButton || !result) return;
  let lastParsedSchedule = null;
  // The Weekly Lookahead Update page saved and parsed a workbook: use it for the reports.
  window.addEventListener("lookahead-weekly:saved", (event) => {
    const detail = event.detail || {};
    if (!detail.storagePath) return;
    lastParsedSchedule = {
      storagePath: detail.storagePath,
      companyName: detail.companyName,
      projectName: detail.projectName,
      startDateKey: detail.startDateKey || "",
      endDateKey: detail.endDateKey || "",
      includeHidden: false,
      taskCount: detail.taskCount || 0,
    };
    if (scheduleResult) {
      scheduleResult.textContent = `Using ${detail.fileName || "the updated schedule"} from Weekly Lookahead Update: ${
        detail.taskCount || 0
      } tasks, ${detail.startDateKey} to ${detail.endDateKey}.`;
      scheduleResult.className = "project-manager-result ok";
    }
    if (scheduleSummary && detail.summary) {
      scheduleSummary.textContent = detail.summary;
      scheduleSummary.classList.remove("hidden");
    }
    renderAssistantComposer();
  });

  const composerProjectSelect = document.getElementById("assistantComposerProjectSelect");
  if (composerProjectSelect) {
    composerProjectSelect.addEventListener("change", async () => {
      const user = resolveSmsUserForAssistant(phoneSelect.value);
      const projectSlug = normalizeProjectSlugClient(composerProjectSelect.value);
      const previous = user ? normalizeProjectSlugClient(user.activeProjectSlug) : "";
      if (!user || !projectSlug || projectSlug === previous) return;
      composerProjectSelect.disabled = true;
      result.textContent = "Switching active project...";
      result.className = "project-manager-result muted small";
      try {
        const payload = { phoneE164: phoneSelect.value, projectSlug };
        const token = composerTokenInput ? composerTokenInput.value.trim() : "";
        if (token) payload.token = token;
        const data = await callDashboardFunction("setActiveProjectCallable", payload);
        user.activeProjectSlug = data.projectSlug || projectSlug;
        result.textContent = `Active project set to ${data.projectName || data.projectSlug || projectSlug}. Messages from this phone now go to it.`;
        result.className = "project-manager-result ok";
      } catch (err) {
        composerProjectSelect.value = previous;
        result.textContent = `Could not switch project: ${err?.message || err}`;
        result.className = "project-manager-result err";
      } finally {
        composerProjectSelect.disabled = false;
        composerProjectSelect.blur();
        renderAssistantComposer();
      }
    });
  }

  const refresh = () => {
    renderAssistantComposer();
  };
  phoneSelect.addEventListener("change", refresh);
  if (schedulePhoneSelect) schedulePhoneSelect.addEventListener("change", refresh);
  bodyInput.addEventListener("input", refresh);
  if (photoInput) photoInput.addEventListener("change", refresh);
  if (audioInput) audioInput.addEventListener("change", refresh);
  if (scheduleFileInput) scheduleFileInput.addEventListener("change", refresh);

  if (transcribeButton && audioInput) {
    transcribeButton.addEventListener("click", async () => {
      const phoneE164 = String(phoneSelect.value || "").trim();
      const file =
        audioInput.files && audioInput.files[0]
          ? audioInput.files[0]
          : null;
      if (!phoneE164) {
        result.textContent = "Select a phone before transcribing a voice note.";
        result.className = "project-manager-result err";
        return;
      }
      if (!file) {
        result.textContent = "Choose an audio file first.";
        result.className = "project-manager-result err";
        return;
      }

      transcribeButton.disabled = true;
      sendButton.disabled = true;
      result.textContent = "Uploading voice note...";
      result.className = "project-manager-result muted small";

      try {
        const user = resolveSmsUserForAssistant(phoneE164);
        const reportDateKey = extractReportDateKeyClient(String(bodyInput.value || "")) || todayDateKeyEastern();
        const projectSlug = normalizeProjectSlugClient(user && user.activeProjectSlug ? user.activeProjectSlug : "");
        const storagePath = [
          "projects",
          sanitizeStorageSegment(projectSlug || "_unassigned", "_unassigned"),
          "audio-drafts",
          sanitizeStorageSegment(reportDateKey, todayDateKeyEastern()),
          `dashboard-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
          sanitizeStorageSegment(file.name || "voice-note", "voice-note"),
        ].join("/");
        const uploaded = await uploadFileToStorage(storagePath, file);
        const payload = {
          phoneE164,
          storagePath: uploaded.storagePath,
          contentType: uploaded.contentType || file.type || "audio/mpeg",
          fileName: uploaded.fileName || file.name || "voice-note",
        };
        const token = composerTokenInput && composerTokenInput.value ? composerTokenInput.value.trim() : "";
        if (token) payload.token = token;
        result.textContent = "Transcribing voice note...";
        const data = await callDashboardFunction("transcribeAssistantAudioCallable", payload);
        const transcript = String(data?.transcript || "").trim();
        if (!transcript) {
          throw new Error("No transcript returned.");
        }
        bodyInput.value = bodyInput.value.trim()
          ? `${bodyInput.value.trim()}\n\n${transcript}`
          : transcript;
        result.textContent = "Transcript loaded into the message box. Review or edit it before sending.";
        result.className = "project-manager-result ok";
        audioInput.value = "";
      } catch (err) {
        result.textContent = `Failed: ${err?.message || err}`;
        result.className = "project-manager-result err";
      } finally {
        renderAssistantComposer();
      }
    });
  }

  sendButton.addEventListener("click", async () => {
    const phoneE164 = String(phoneSelect.value || "").trim();
    const body = String(bodyInput.value || "").trim();
    if (!phoneE164 || !body) {
      result.textContent = "Select a phone and enter a message first.";
      result.className = "project-manager-result err";
      return;
    }

    sendButton.disabled = true;
    result.textContent = "Sending to assistant...";
    result.className = "project-manager-result muted small";

    try {
      const payload = { phoneE164, body };
      const user = resolveSmsUserForAssistant(phoneE164);
      const reportDateKey = extractReportDateKeyClient(body) || todayDateKeyEastern();
      const projectSlug = normalizeProjectSlugClient(user && user.activeProjectSlug ? user.activeProjectSlug : "");
      const files = photoInput && photoInput.files ? Array.from(photoInput.files) : [];
      if (files.length) {
        result.textContent = `Uploading ${files.length} photo${files.length === 1 ? "" : "s"}...`;
        const uploadBatchId = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
        payload.uploadedMedia = [];
        for (let i = 0; i < files.length; i += 1) {
          const file = await normalizeImageForPdf(files[i], { preferredType: "image/jpeg", quality: 0.9 });
          const storagePath = [
            "projects",
            sanitizeStorageSegment(projectSlug || "_unassigned", "_unassigned"),
            "media",
            sanitizeStorageSegment(reportDateKey, todayDateKeyEastern()),
            `dashboard-${uploadBatchId}`,
            `${String(i + 1).padStart(2, "0")}-${sanitizeStorageSegment(file.name || `image-${i + 1}`, `image-${i + 1}`)}`,
          ].join("/");
          payload.uploadedMedia.push(await uploadFileToStorage(storagePath, file));
        }
      }
      const token = composerTokenInput && composerTokenInput.value ? composerTokenInput.value.trim() : "";
      if (token) payload.token = token;
      const data = await callDashboardFunction("sendAssistantMessageCallable", payload);
      result.textContent = data.replyText || "Saved.";
      result.className = "project-manager-result ok";
      bodyInput.value = "";
      if (photoInput) photoInput.value = "";
    } catch (err) {
      result.textContent = `Failed: ${err?.message || err}`;
      result.className = "project-manager-result err";
    } finally {
      renderAssistantComposer();
    }
  });

  // Choosing a workbook fills Start, End, Company and Project from it (read on this device, nothing is uploaded).
  // A field you typed in yourself is kept; one still blank, at its default or filled from an earlier file is replaced.
  if (scheduleFileInput && scheduleResult) {
    const filledByFile = new Map();
    const fillFromFile = (input, value, defaults = []) => {
      if (!input || !value) return "skip";
      const current = String(input.value || "").trim();
      if (current && current !== filledByFile.get(input) && !defaults.includes(current) && current !== value) return "kept";
      input.value = value;
      filledByFile.set(input, value);
      return "filled";
    };
    const shortDay = (dateKey) =>
      new Date(`${dateKey}T12:00:00Z`).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
    scheduleFileInput.addEventListener("change", async () => {
      lastParsedSchedule = null;
      renderAssistantComposer();
      const file = scheduleFileInput.files && scheduleFileInput.files[0] ? scheduleFileInput.files[0] : null;
      if (!file || !/\.xlsx$/i.test(String(file.name || ""))) return;
      scheduleResult.textContent = "Reading the workbook...";
      scheduleResult.className = "project-manager-result muted small";
      try {
        const details = await readLookaheadDetails(file);
        if ((scheduleFileInput.files && scheduleFileInput.files[0]) !== file) return;
        const kept = [];
        const fields = [
          ["Start date", scheduleStartInput, details.startDateKey, []],
          ["End date", scheduleEndInput, details.endDateKey, []],
          ["Company", scheduleCompanyInput, details.companyName, ["Matheson"]],
          ["Project", scheduleProjectInput, details.projectName, []],
        ];
        for (const [label, input, value, defaults] of fields) {
          if (fillFromFile(input, value, defaults) === "kept") kept.push(label);
        }
        const bits = [];
        if (details.startDateKey && details.endDateKey) bits.push(`${shortDay(details.startDateKey)} to ${shortDay(details.endDateKey)}`);
        if (details.companyName) bits.push(details.companyName);
        if (details.projectName) bits.push(details.projectName);
        scheduleResult.textContent =
          `${details.layout === "matheson" ? "Matheson 3 Week Look Ahead" : "3 Weeks Look Ahead"}: ${bits.join(", ") || "read"}.` +
          (kept.length ? ` Kept what you typed in ${kept.join(", ")}.` : "") +
          " Press Upload and parse schedule next.";
        scheduleResult.className = "project-manager-result ok";
      } catch (err) {
        scheduleResult.textContent = `Couldn't read the workbook on this device (${err?.message || err}). You can still upload and parse it.`;
        scheduleResult.className = "project-manager-result err";
      }
    });
  }

  if (scheduleParseButton && scheduleFileInput && scheduleResult && scheduleSummary) {
    scheduleParseButton.addEventListener("click", async () => {
      const file =
        scheduleFileInput.files && scheduleFileInput.files[0] ? scheduleFileInput.files[0] : null;
      if (!file) {
        scheduleResult.textContent = "Choose an Excel workbook first.";
        scheduleResult.className = "project-manager-result err";
        scheduleSummary.classList.add("hidden");
        scheduleSummary.textContent = "";
        return;
      }
      if (!/\.xlsx$/i.test(String(file.name || ""))) {
        scheduleResult.textContent = "Only .xlsx workbooks are supported right now.";
        scheduleResult.className = "project-manager-result err";
        scheduleSummary.classList.add("hidden");
        scheduleSummary.textContent = "";
        return;
      }

      scheduleParseButton.disabled = true;
      scheduleResult.textContent = "Uploading schedule workbook...";
      scheduleResult.className = "project-manager-result muted small";
      scheduleSummary.classList.add("hidden");
      scheduleSummary.textContent = "";

      try {
        const user = resolveSmsUserForAssistant(schedulePhoneSelect ? schedulePhoneSelect.value : "");
        const activeProject = getActiveProjectRecordForUser(user);
        const fallbackProjectName =
          activeProject && (activeProject.name || activeProject.slug || activeProject.id)
            ? activeProject.name || activeProject.slug || activeProject.id
            : "";
        const storagePath = [
          "branding",
          "lookahead",
          `${Date.now()}-${sanitizeStorageSegment(file.name || "lookahead.xlsx", "lookahead.xlsx")}`,
        ].join("/");
        const uploaded = await uploadFileToStorage(storagePath, file);

        scheduleResult.textContent = "Parsing uploaded workbook...";
        const payload = {
          storagePath: uploaded.storagePath,
          includeHidden: false,
          companyName: String(scheduleCompanyInput?.value || "").trim() || "Matheson",
          projectName: String(scheduleProjectInput?.value || "").trim() || fallbackProjectName || "Docksteader Paramedic Station",
        };
        const startDateKey = String(scheduleStartInput?.value || "").trim();
        const endDateKey = String(scheduleEndInput?.value || "").trim();
        if (startDateKey) payload.startDateKey = startDateKey;
        if (endDateKey) payload.endDateKey = endDateKey;
        const token = scheduleTokenInput && scheduleTokenInput.value ? scheduleTokenInput.value.trim() : "";
        if (token) payload.token = token;

        const data = await callDashboardFunction("parseLookaheadScheduleCallable", payload);
        scheduleResult.textContent = `Parsed ${data.taskCount || 0} tasks from ${data.window?.startDateKey || "?"} to ${data.window?.endDateKey || "?"}.`;
        scheduleResult.className = "project-manager-result ok";
        scheduleSummary.textContent = data.summary || "";
        scheduleSummary.classList.remove("hidden");
        lastParsedSchedule = {
          storagePath: uploaded.storagePath,
          companyName: payload.companyName,
          projectName: payload.projectName,
          startDateKey: startDateKey || "",
          endDateKey: endDateKey || "",
          includeHidden: false,
          taskCount: data.taskCount || 0,
        };
      } catch (err) {
        scheduleResult.textContent = `Failed: ${err?.message || err}`;
        scheduleResult.className = "project-manager-result err";
        scheduleSummary.classList.add("hidden");
        scheduleSummary.textContent = "";
        lastParsedSchedule = null;
      } finally {
        renderAssistantComposer();
      }
    });
  }

  if (scheduleCreateReportButton && scheduleResult) {
    scheduleCreateReportButton.addEventListener("click", async () => {
      const phoneE164 = String((schedulePhoneSelect && schedulePhoneSelect.value) || "").trim();
      if (!phoneE164) {
        scheduleResult.textContent = "Select a phone before creating the report.";
        scheduleResult.className = "project-manager-result err";
        return;
      }

      scheduleCreateReportButton.disabled = true;
      scheduleResult.textContent = "Creating Activities report PDF...";
      scheduleResult.className = "project-manager-result muted small";
      try {
        let storagePath = lastParsedSchedule && lastParsedSchedule.storagePath
          ? String(lastParsedSchedule.storagePath)
          : "";
        if (!storagePath) {
          const file =
            scheduleFileInput && scheduleFileInput.files && scheduleFileInput.files[0]
              ? scheduleFileInput.files[0]
              : null;
          if (!file) {
            scheduleResult.textContent = "Parse a schedule first or choose an Excel file.";
            scheduleResult.className = "project-manager-result err";
            return;
          }
          if (!/\.xlsx$/i.test(String(file.name || ""))) {
            scheduleResult.textContent = "Only .xlsx workbooks are supported.";
            scheduleResult.className = "project-manager-result err";
            return;
          }
          scheduleResult.textContent = "Uploading schedule workbook...";
          const uploaded = await uploadFileToStorage(
            [
              "branding",
              "lookahead",
              `${Date.now()}-${sanitizeStorageSegment(file.name || "lookahead.xlsx", "lookahead.xlsx")}`,
            ].join("/"),
            file
          );
          storagePath = uploaded.storagePath;
        }

        const payload = {
          phoneE164,
          storagePath,
          companyName:
            String(scheduleCompanyInput?.value || "").trim() ||
            (lastParsedSchedule && lastParsedSchedule.companyName) ||
            "Matheson",
          projectName:
            String(scheduleProjectInput?.value || "").trim() ||
            (lastParsedSchedule && lastParsedSchedule.projectName) ||
            "Docksteader Paramedic Station",
          includeHidden: false,
        };
        const activeUser = resolveSmsUserForAssistant(phoneE164);
        const activeProject = getActiveProjectRecordForUser(activeUser);
        const activeProjectSlug = normalizeProjectSlugClient(
          activeProject && (activeProject.slug || activeProject.id) ? activeProject.slug || activeProject.id : ""
        );
        if (activeProjectSlug) payload.projectSlug = activeProjectSlug;
        const startDateKey =
          String(scheduleStartInput?.value || "").trim() ||
          (lastParsedSchedule && lastParsedSchedule.startDateKey) ||
          "";
        const endDateKey =
          String(scheduleEndInput?.value || "").trim() ||
          (lastParsedSchedule && lastParsedSchedule.endDateKey) ||
          "";
        if (startDateKey) payload.startDateKey = startDateKey;
        if (endDateKey) payload.endDateKey = endDateKey;
        const token = scheduleTokenInput && scheduleTokenInput.value ? scheduleTokenInput.value.trim() : "";
        if (token) payload.token = token;
        scheduleResult.textContent = "Creating Activities report PDF...";
        const data = await callDashboardFunction("createLookaheadActivitiesReportCallable", payload);
        const title = data.reportTitle || "Activities report";
        const linkLine = data.downloadURL ? ` Download: ${data.downloadURL}` : "";
        const signWarn =
          data.downloadUrlError && data.downloadURL
            ? ` Note: signed download URL failed (${String(data.downloadUrlError).slice(0, 120)}); link may save with a long auto-generated name.`
            : "";
        const weatherLine =
          data.weatherSummary && Array.isArray(data.weatherSummary.summaryItems) && data.weatherSummary.summaryItems.length
            ? ` Weather: ${data.weatherSummary.summaryItems[0]}`
            : "";
        scheduleResult.textContent =
          `${title} saved.${linkLine}${signWarn}${weatherLine}`.trim();
        scheduleResult.className = "project-manager-result ok";
        lastParsedSchedule = {
          storagePath,
          companyName: payload.companyName,
          projectName: payload.projectName,
          startDateKey,
          endDateKey,
          includeHidden: false,
          taskCount: Number(data.taskCount || 0),
        };
      } catch (err) {
        scheduleResult.textContent = `Failed: ${formatUiError(err)}`;
        scheduleResult.className = "project-manager-result err";
      } finally {
        scheduleCreateReportButton.disabled = false;
      }
    });
  }

  if (scheduleCreateCloseoutButton && scheduleResult) {
    scheduleCreateCloseoutButton.addEventListener("click", async () => {
      const phoneE164 = String((schedulePhoneSelect && schedulePhoneSelect.value) || "").trim();
      if (!phoneE164) {
        scheduleResult.textContent = "Select a phone before creating the closeout report.";
        scheduleResult.className = "project-manager-result err";
        return;
      }

      scheduleCreateCloseoutButton.disabled = true;
      scheduleResult.textContent = "Creating Closeout report PDF...";
      scheduleResult.className = "project-manager-result muted small";

      try {
        let storagePath = lastParsedSchedule && lastParsedSchedule.storagePath
          ? String(lastParsedSchedule.storagePath)
          : "";
        if (!storagePath) {
          const file =
            scheduleFileInput && scheduleFileInput.files && scheduleFileInput.files[0]
              ? scheduleFileInput.files[0]
              : null;
          if (!file) {
            scheduleResult.textContent = "Parse a schedule first or choose an Excel file.";
            scheduleResult.className = "project-manager-result err";
            return;
          }
          const uploaded = await uploadFileToStorage(
            [
              "branding",
              "lookahead",
              `${Date.now()}-${sanitizeStorageSegment(file.name || "lookahead.xlsx", "lookahead.xlsx")}`,
            ].join("/"),
            file
          );
          storagePath = uploaded.storagePath;
        }

        const activeUser = resolveSmsUserForAssistant(phoneE164);
        const activeProject = getActiveProjectRecordForUser(activeUser);
        const activeProjectSlug = normalizeProjectSlugClient(
          activeProject && (activeProject.slug || activeProject.id) ? activeProject.slug || activeProject.id : ""
        );
        if (!activeProjectSlug) {
          scheduleResult.textContent = "Set an active project first. The closeout report compares schedules within one project.";
          scheduleResult.className = "project-manager-result err";
          return;
        }

        const payload = {
          phoneE164,
          projectSlug: activeProjectSlug,
          storagePath,
          companyName:
            String(scheduleCompanyInput?.value || "").trim() ||
            (lastParsedSchedule && lastParsedSchedule.companyName) ||
            "Matheson",
          projectName:
            String(scheduleProjectInput?.value || "").trim() ||
            (lastParsedSchedule && lastParsedSchedule.projectName) ||
            "Docksteader Paramedic Station",
        };
        const token = scheduleTokenInput && scheduleTokenInput.value ? scheduleTokenInput.value.trim() : "";
        if (token) payload.token = token;

        const data = await callDashboardFunction("createLookaheadCloseoutReportCallable", payload);
        const summary = data.summary
          ? ` Completed ${data.summary.completed}, ongoing ${data.summary.ongoing}, delayed ${data.summary.delayed}.`
          : "";
        scheduleResult.textContent =
          `${data.reportTitle || "Closeout report"} saved.${data.downloadURL ? ` Download: ${data.downloadURL}` : ""}${summary}`.trim();
        scheduleResult.className = "project-manager-result ok";
      } catch (err) {
        scheduleResult.textContent = `Failed: ${formatUiError(err)}`;
        scheduleResult.className = "project-manager-result err";
      } finally {
        scheduleCreateCloseoutButton.disabled = false;
      }
    });
  }
}

function formatAuthLabel(user) {
  if (!user) return "-";
  if (user.displayName && user.email) return `${user.displayName} (${user.email})`;
  return user.email || user.displayName || user.uid;
}

function setIosShortcutsUiState(data = {}) {
  const enabled = data.enabled === true;
  if (iosShortcutsEnabledEl) iosShortcutsEnabledEl.checked = enabled;
  if (iosShortcutsStatusPillEl) {
    iosShortcutsStatusPillEl.textContent = enabled ? "Enabled" : "Disabled";
    iosShortcutsStatusPillEl.className = enabled ? "pill pill-user" : "pill pill-warn";
  }
  if (iosShortcutsWebhookUrlEl && data.webhookUrl) iosShortcutsWebhookUrlEl.value = data.webhookUrl;
  if (iosShortcutsTokenEl && data.token) {
    iosShortcutsTokenEl.type = "text";
    iosShortcutsTokenEl.value = data.token;
  } else if (iosShortcutsTokenEl && !iosShortcutsTokenEl.value) {
    iosShortcutsTokenEl.type = "password";
    iosShortcutsTokenEl.placeholder = data.tokenLast4
      ? `Token saved ending in ${data.tokenLast4}. Regenerate to reveal a new token.`
      : "Generate a token to reveal it once";
  }
  if (iosShortcutsResultEl) {
    const phone = data.approvedPhoneE164 ? ` Approved phone: ${data.approvedPhoneE164}.` : "";
    const token = data.token
      ? " Copy the token now; it will not be shown again."
      : data.tokenLast4
        ? ` Token ending in ${data.tokenLast4} is stored.`
        : " No token generated yet.";
    iosShortcutsResultEl.textContent = `${enabled ? "Integration enabled." : "Integration disabled."}${phone}${token}`;
    iosShortcutsResultEl.className = "project-manager-result muted small";
  }
}

async function loadIosShortcutsIntegration() {
  if (!iosShortcutsResultEl) return;
  iosShortcutsResultEl.textContent = "Loading integration status.";
  try {
    const data = await callDashboardFunction("getIosShortcutsIntegrationCallable", {});
    setIosShortcutsUiState(data);
  } catch (err) {
    iosShortcutsResultEl.textContent = `Could not load iOS Shortcuts integration: ${formatUiError(err)}`;
    iosShortcutsResultEl.className = "project-manager-result err";
    if (iosShortcutsStatusPillEl) {
      iosShortcutsStatusPillEl.textContent = "Unavailable";
      iosShortcutsStatusPillEl.className = "pill pill-warn";
    }
  }
}

function initIosShortcutsIntegration() {
  if (iosShortcutsCopyUrlBtn) {
    iosShortcutsCopyUrlBtn.addEventListener("click", async () => {
      try {
        await copyTextToClipboard(iosShortcutsWebhookUrlEl?.value || "");
        if (iosShortcutsResultEl) iosShortcutsResultEl.textContent = "Webhook URL copied.";
      } catch (err) {
        if (iosShortcutsResultEl) iosShortcutsResultEl.textContent = `Copy failed: ${formatUiError(err)}`;
      }
    });
  }
  if (iosShortcutsCopyTokenBtn) {
    iosShortcutsCopyTokenBtn.addEventListener("click", async () => {
      try {
        await copyTextToClipboard(iosShortcutsTokenEl?.value || "");
        if (iosShortcutsResultEl) iosShortcutsResultEl.textContent = "Token copied.";
      } catch (err) {
        if (iosShortcutsResultEl) iosShortcutsResultEl.textContent = `Copy failed: ${formatUiError(err)}`;
      }
    });
  }
  const generate = async () => {
    if (iosShortcutsResultEl) iosShortcutsResultEl.textContent = "Generating token.";
    const data = await callDashboardFunction("generateIosShortcutsTokenCallable", {});
    setIosShortcutsUiState(data);
  };
  if (iosShortcutsGenerateBtn) {
    iosShortcutsGenerateBtn.addEventListener("click", async () => {
      try {
        await generate();
      } catch (err) {
        if (iosShortcutsResultEl) {
          iosShortcutsResultEl.textContent = `Generate failed: ${formatUiError(err)}`;
          iosShortcutsResultEl.className = "project-manager-result err";
        }
      }
    });
  }
  if (iosShortcutsRegenerateBtn) {
    iosShortcutsRegenerateBtn.addEventListener("click", async () => {
      try {
        await generate();
      } catch (err) {
        if (iosShortcutsResultEl) {
          iosShortcutsResultEl.textContent = `Regenerate failed: ${formatUiError(err)}`;
          iosShortcutsResultEl.className = "project-manager-result err";
        }
      }
    });
  }
  if (iosShortcutsDisableBtn) {
    iosShortcutsDisableBtn.addEventListener("click", async () => {
      try {
        const data = await callDashboardFunction("disableIosShortcutsIntegrationCallable", {});
        if (iosShortcutsTokenEl) {
          iosShortcutsTokenEl.value = "";
          iosShortcutsTokenEl.type = "password";
        }
        setIosShortcutsUiState(data);
      } catch (err) {
        if (iosShortcutsResultEl) {
          iosShortcutsResultEl.textContent = `Disable failed: ${formatUiError(err)}`;
          iosShortcutsResultEl.className = "project-manager-result err";
        }
      }
    });
  }
}

function showSignedOutState() {
  currentAppAccess = null;
  stopAdminListeners();
  resetAdminCaches();
  clearAdminPanels();
  syncAccessControlledUi();
  if (authPanelEl) authPanelEl.classList.remove("hidden");
  if (appPanelEl) appPanelEl.classList.add("hidden");
  if (adminUserLabelEl) adminUserLabelEl.textContent = "-";
  if (iosShortcutsTokenEl) iosShortcutsTokenEl.value = "";
  if (iosShortcutsResultEl) iosShortcutsResultEl.textContent = "Sign in to manage iOS Shortcuts integration.";
  setStatusInfo("Sign in required", "Admin data stays locked until you authenticate.");
  applyView(currentRequestedView());
}

async function showSignedInState(user) {
  if (authPanelEl) authPanelEl.classList.add("hidden");
  if (appPanelEl) appPanelEl.classList.remove("hidden");
  if (adminUserLabelEl) adminUserLabelEl.textContent = formatAuthLabel(user);
  setStatusInfo("Connecting...", "Loading account access.");
  currentAppAccess = await callDashboardFunction("getDashboardAccessCallable", {});
  syncDailyPdfPhoneFromAccess();
  syncAccessControlledUi();
  applyView(currentRequestedView());
  const roleLabel = currentAppAccess && currentAppAccess.role ? String(currentAppAccess.role) : "user";
  setStatusInfo("Connecting...", `Access level: ${roleLabel}. Starting secure Firestore subscriptions.`);
  startAdminListeners();
  await loadIosShortcutsIntegration();
}

function initAuthGate() {
  if (authSignInBtn) {
    authSignInBtn.addEventListener("click", async () => {
      if (authErrorEl) authErrorEl.textContent = "";
      const provider = new GoogleAuthProvider();
      provider.setCustomParameters({ prompt: "select_account" });
      try {
        await signInWithPopup(auth, provider);
      } catch (err) {
        if (authErrorEl) authErrorEl.textContent = err?.message || String(err);
      }
    });
  }

  if (authSignOutBtn) {
    authSignOutBtn.addEventListener("click", async () => {
      await signOut(auth);
    });
  }

  onAuthStateChanged(auth, async (user) => {
    if (!user) {
      showSignedOutState();
      return;
    }
    try {
      await showSignedInState(user);
    } catch (err) {
      if (authErrorEl) authErrorEl.textContent = err?.message || String(err);
      showSignedOutState();
    }
  });
}

initNavigation();
initMediaViewer();
initDailyReportTitleEditor();
initDailyPdfFromDashboard();
initProjectManager();
initMemberManager();
initLabourPage();
initProcoreDataBrowser();
initIosShortcutsIntegration();
initProjectNotesRequestForm();
initApprovals();
initHomeTodos();
initAssistantComposer();
initLookaheadWeekly({ uploadLookaheadFile, callDashboardFunction });
initAuthGate();
