'use strict';

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const axios = require('axios');

/**
 * Validate a relative webform path (the value of `?file=...` for /file_download).
 * Rejects directory traversal, absolute paths, backslashes, and null bytes so
 * invalid requests are caught locally without consuming DSFP's rate-limit quota.
 */
function validateWebformRelativePath(relPath) {
    if (!relPath || typeof relPath !== 'string') {
        throw new Error('Download file path is empty');
    }
    const cleaned = relPath.trim();
    if (!cleaned || cleaned.includes('\0') || cleaned.includes('\\')) {
        throw new Error(`Invalid webform file path: ${relPath}`);
    }
    if (cleaned.startsWith('/') || cleaned.endsWith('/')) {
        throw new Error(`Invalid webform file path: ${relPath}`);
    }
    const segments = cleaned.split('/');
    for (const seg of segments) {
        if (!seg || seg === '.' || seg === '..') {
            throw new Error(`Directory traversal rejected in file path: ${relPath}`);
        }
    }
    return cleaned;
}

/**
 * Encode each path segment of a validated relative webform path for use in
 * `/file_download?file=<path>`, keeping `/` separators readable.
 */
function encodeWebformPath(relPath) {
    return relPath.split('/').map(seg => encodeURIComponent(seg)).join('/');
}

/**
 * Extract the base filename (e.g. `sample_33801.mzML`) from a DSFP `/file_download`
 * URL (encoded or unencoded) or a legacy direct S3 URL.
 */
function extractMzmlFilename(rawUrl) {
    if (!rawUrl || typeof rawUrl !== 'string') return '';
    const trimmed = rawUrl.trim();
    if (!trimmed) return '';

    let candidatePath = trimmed;
    try {
        const parsed = new URL(trimmed, 'https://dsfp.norman-data.eu');
        if (parsed.pathname.endsWith('/file_download') && parsed.searchParams.has('file')) {
            candidatePath = parsed.searchParams.get('file') || '';
        } else {
            candidatePath = decodeURIComponent(parsed.pathname);
        }
    } catch {
        // Fallback for non-standard strings
        const qIdx = trimmed.indexOf('?');
        candidatePath = qIdx >= 0 ? trimmed.slice(0, qIdx) : trimmed;
    }

    const parts = candidatePath.split('/').filter(Boolean);
    const base = parts.length ? parts[parts.length - 1] : '';
    return base.replace(/[<>:"/\\|?*\x00-\x1f]/g, '_');
}

/**
 * Normalize a raw mzML URL from DSFP's `files.csv` into an authenticated
 * `/file_download?file=<path>` URL on `baseUrl`.
 *
 * Supports:
 *   - Absolute or relative `/file_download?file=...` URLs (encoded or unencoded)
 *   - `s3://webform/...` URIs
 *   - Legacy direct S3 HTTP(S) URLs containing `/webform/...`
 *
 * Returns `{ downloadUrl, relativePath, filename, isDsfpOrigin }`.
 */
function normalizeDownloadTarget(rawUrl, baseUrl) {
    if (!rawUrl || typeof rawUrl !== 'string') {
        throw new Error('Download URL is required');
    }
    const trimmed = rawUrl.trim();
    const base = String(baseUrl || 'https://dsfp.norman-data.eu').replace(/\/+$/, '');
    const baseOrigin = new URL(base).origin;

    // s3://webform/<path>
    if (trimmed.startsWith('s3://webform/')) {
        const relPath = validateWebformRelativePath(trimmed.slice('s3://webform/'.length));
        return {
            downloadUrl: `${base}/file_download?file=${encodeWebformPath(relPath)}`,
            relativePath: relPath,
            filename: extractMzmlFilename(relPath),
            isDsfpOrigin: true
        };
    }

    let parsed;
    try {
        parsed = new URL(trimmed, base);
    } catch {
        throw new Error(`Invalid download URL: ${trimmed}`);
    }

    // Already a /file_download?file=... route on DSFP
    if (parsed.pathname === '/file_download' && parsed.searchParams.has('file')) {
        const rawParam = parsed.searchParams.get('file') || '';
        const relPath = validateWebformRelativePath(rawParam);
        return {
            downloadUrl: `${base}/file_download?file=${encodeWebformPath(relPath)}`,
            relativePath: relPath,
            filename: extractMzmlFilename(relPath),
            isDsfpOrigin: true
        };
    }

    // Legacy direct S3 URL pointing into /webform/...
    const decodedPathname = decodeURIComponent(parsed.pathname);
    const webformIdx = decodedPathname.indexOf('/webform/');
    if (webformIdx !== -1) {
        const relPath = validateWebformRelativePath(decodedPathname.slice(webformIdx + '/webform/'.length));
        return {
            downloadUrl: `${base}/file_download?file=${encodeWebformPath(relPath)}`,
            relativePath: relPath,
            filename: extractMzmlFilename(relPath),
            isDsfpOrigin: true
        };
    }

    // Standard JSON download route: /file_download/standard/<sample_id>
    const stdMatch = /^\/file_download\/standard\/([0-9]{1,64})$/.exec(parsed.pathname);
    if (stdMatch) {
        const sampleId = stdMatch[1];
        return {
            downloadUrl: `${base}/file_download/standard/${sampleId}`,
            relativePath: `standard/${sampleId}/${sampleId}-standard.json`,
            filename: `${sampleId}-standard.json`,
            isDsfpOrigin: true
        };
    }

    // Any other URL: do NOT send DSFP cookies unless it's on the DSFP origin.
    return {
        downloadUrl: parsed.toString(),
        relativePath: null,
        filename: extractMzmlFilename(parsed.toString()),
        isDsfpOrigin: parsed.origin === baseOrigin
    };
}

/**
 * Given a parsed row object from `/data/<collection_id>/files.csv`, select the
 * exact `fullscanpositive` URL that `models/parse/runtime.R` will feed to
 * `xcms::xcmsSet()`. Mirrors the fallback order in `runtime.R`:
 *   1. data_fullscan
 *   2. data_dependent
 *   3. lowest collision-energy entry in files_per_collision_channel
 *   4. data_independent
 */
function selectFullscanUrlFromFilesRow(row) {
    if (!row || typeof row !== 'object') return null;

    const clean = v => {
        if (v == null) return '';
        const s = String(v).trim();
        return (!s || s.toUpperCase() === 'NA') ? '' : s;
    };

    const fullscan = clean(row.data_fullscan);
    if (fullscan) return fullscan;

    const dd = clean(row.data_dependent);
    if (dd) return dd;

    const perChannel = clean(row.files_per_collision_channel);
    if (perChannel) {
        const lines = perChannel
            .split(/\r?\n/)
            .map(l => l.trim().replace(/:https:/g, 'https:'))
            .filter(Boolean);
        const urls = [];
        const channels = [];
        for (const line of lines) {
            if (/^https?:\/\//i.test(line) || line.startsWith('/file_download') || line.startsWith('s3://')) {
                urls.push(line);
            } else {
                channels.push(line);
            }
        }
        if (urls.length > 0) {
            if (channels.length >= urls.length) {
                let bestIdx = 0;
                let bestCe = Number(channels[0]);
                for (let i = 1; i < urls.length; i++) {
                    const ce = Number(channels[i]);
                    if (!Number.isNaN(ce) && (Number.isNaN(bestCe) || ce < bestCe)) {
                        bestCe = ce;
                        bestIdx = i;
                    }
                }
                return urls[bestIdx];
            }
            return urls[0];
        }
    }

    const di = clean(row.data_independent);
    if (di) return di;

    return null;
}

/**
 * Parse an HTTP `Retry-After` header (integer seconds or HTTP-date) into
 * milliseconds to wait. Returns `defaultMs` if missing or unparseable.
 */
function parseRetryAfterMs(headerValue, defaultMs = 60_000, nowMs = Date.now()) {
    if (headerValue == null || headerValue === '') return defaultMs;
    const raw = String(headerValue).trim();
    if (/^\d+$/.test(raw)) {
        const secs = parseInt(raw, 10);
        return Math.max(1000, secs * 1000);
    }
    const parsedDate = Date.parse(raw);
    if (!Number.isNaN(parsedDate)) {
        return Math.max(1000, parsedDate - nowMs);
    }
    return defaultMs;
}

function formatDurationShort(ms) {
    const totalSec = Math.max(1, Math.ceil(ms / 1000));
    const mins = Math.floor(totalSec / 60);
    const secs = totalSec % 60;
    if (mins > 0) return `${mins}m ${secs}s`;
    return `${secs}s`;
}

/**
 * Creates a per-user, serialized, rate-limit-aware DSFP download manager.
 *
 * Key invariants:
 *   - Authenticates to DSFP `/file_download` using the signed-in user's Drupal
 *     session cookie (never leaks cookies to other origins or containers).
 *   - Serializes downloads per user (1 active download at a time) to prevent
 *     Drupal Flood lock contention (503) and PHP worker exhaustion.
 *   - Deduplicates both cached files on disk and concurrent in-flight requests.
 *   - Respects HTTP 429 + `Retry-After` dynamically without hardcoding a fixed
 *     request limit.
 *   - Streams to a `.part` file, verifies completion (non-HTML, non-empty, and
 *     matching `Content-Length` if provided), and atomically renames on success.
 */
function createDsfpDownloadManager({
    baseUrl,
    cacheDir,
    getSessionCookie,
    refreshSessionCookie,
    httpClient = axios,
    sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms)),
    now = () => Date.now(),
    maxRateLimitRetries = 6,
    maxLockRetries = 3,
    defaultRetryAfterMs = 60_000,
    lockRetryBaseMs = 3_000,
    downloadTimeoutMs = 30 * 60 * 1000
}) {
    const normalizedBaseUrl = String(baseUrl || 'https://dsfp.norman-data.eu').replace(/\/+$/, '');

    // userKey -> { tail: Promise, rateLimitedUntil: number, queuedCount: number, activeDownload: string|null, recentRequests: number[] }
    const userStates = new Map();

    // cachePath -> { promise: Promise, listeners: Set<fn> }
    const inFlight = new Map();

    function getUserState(userKey) {
        const key = String(userKey || 'anonymous');
        if (!userStates.has(key)) {
            userStates.set(key, {
                tail: Promise.resolve(),
                rateLimitedUntil: 0,
                queuedCount: 0,
                activeDownload: null,
                recentRequests: []
            });
        }
        return userStates.get(key);
    }

    function recordRequestTimestamp(userState) {
        const cutoff = now() - 3600_000;
        userState.recentRequests = userState.recentRequests.filter(ts => ts >= cutoff);
        userState.recentRequests.push(now());
    }

    function resolveCachePath(target) {
        if (target.relativePath) {
            // Keep cache organized under cacheDir/<safe-relative-path>
            const safeSegments = target.relativePath
                .split('/')
                .map(s => s.replace(/[<>:"/\\|?*\x00-\x1f]/g, '_'));
            return path.join(cacheDir, ...safeSegments);
        }
        const hash = crypto.createHash('sha256').update(target.downloadUrl).digest('hex').slice(0, 16);
        const filename = target.filename || 'download.mzML';
        return path.join(cacheDir, 'other', `${hash}-${filename}`);
    }

    function isCachedOnDisk(destPath) {
        try {
            const st = fs.statSync(destPath);
            return st.isFile() && st.size > 0;
        } catch {
            return false;
        }
    }

    function notifyListeners(listeners, event) {
        for (const fn of listeners) {
            try { fn(event); } catch { /* ignore listener errors */ }
        }
    }

    async function performSingleAttempt(downloadUrl, destPath, cookieHeader, isDsfpOrigin, onStreamProgress) {
        const headers = {
            'User-Agent': 'DSFP-Dashboard-Downloader/1.0',
            'Accept': 'application/octet-stream, */*;q=0.5'
        };
        if (isDsfpOrigin && cookieHeader) {
            headers['Cookie'] = cookieHeader;
        }

        const response = await httpClient.get(downloadUrl, {
            headers,
            responseType: 'stream',
            maxRedirects: 0,
            validateStatus: () => true,
            timeout: downloadTimeoutMs
        });

        const status = response.status;
        const respHeaders = response.headers || {};

        // Close/drain any non-200 body stream so sockets are not leaked.
        if (status !== 200) {
            if (response.data && typeof response.data.destroy === 'function') {
                response.data.destroy();
            }
            const err = new Error(`HTTP ${status}`);
            err.status = status;
            err.headers = respHeaders;
            return { ok: false, status, headers: respHeaders };
        }

        // Guard against Drupal returning an HTML login/error page with 200 OK.
        const contentType = String(respHeaders['content-type'] || '').toLowerCase();
        if (contentType.includes('text/html')) {
            if (response.data && typeof response.data.destroy === 'function') {
                response.data.destroy();
            }
            return { ok: false, status: 401, headers: respHeaders, htmlLoginPage: true };
        }

        const expectedLengthRaw = respHeaders['content-length'];
        const expectedLength = expectedLengthRaw != null && /^\d+$/.test(String(expectedLengthRaw))
            ? parseInt(String(expectedLengthRaw), 10)
            : null;

        fs.mkdirSync(path.dirname(destPath), { recursive: true });
        const partPath = `${destPath}.${process.pid}.${Date.now()}.part`;
        const writer = fs.createWriteStream(partPath);

        let bytesDownloaded = 0;
        let lastProgressAt = 0;

        try {
            await new Promise((resolve, reject) => {
                let settled = false;
                const fail = (err) => {
                    if (settled) return;
                    settled = true;
                    writer.destroy();
                    if (response.data && typeof response.data.destroy === 'function') {
                        response.data.destroy();
                    }
                    reject(err);
                };

                response.data.on('data', (chunk) => {
                    bytesDownloaded += chunk.length;
                    const t = now();
                    if (t - lastProgressAt >= 400) {
                        lastProgressAt = t;
                        onStreamProgress(bytesDownloaded, expectedLength);
                    }
                });
                response.data.on('error', fail);
                writer.on('error', fail);
                writer.on('finish', () => {
                    if (settled) return;
                    settled = true;
                    resolve();
                });

                response.data.pipe(writer);
            });

            if (bytesDownloaded === 0) {
                throw new Error('Downloaded file was empty (0 bytes)');
            }
            if (expectedLength !== null && bytesDownloaded !== expectedLength) {
                throw new Error(`Incomplete download: received ${bytesDownloaded} of ${expectedLength} bytes`);
            }

            // Atomic move into final cache location.
            fs.renameSync(partPath, destPath);
            onStreamProgress(bytesDownloaded, expectedLength);
            return { ok: true, status: 200, bytesDownloaded };
        } catch (err) {
            try { if (fs.existsSync(partPath)) fs.unlinkSync(partPath); } catch { /* ignore */ }
            throw err;
        }
    }

    async function executeQueuedDownload(userKey, target, destPath, listeners) {
        const userState = getUserState(userKey);

        // Re-check disk cache once we reach the front of the queue.
        if (isCachedOnDisk(destPath)) {
            notifyListeners(listeners, {
                phase: 'downloading',
                statusMessage: `Using cached ${target.filename}`,
                cached: true
            });
            return { localPath: destPath, filename: target.filename, cached: true };
        }

        let authRefreshed = false;
        let rateLimitAttempts = 0;
        let lockAttempts = 0;

        userState.activeDownload = target.filename;
        try {
            while (true) {
                // Respect any active per-user rate-limit window before sending a request.
                const remainingWait = userState.rateLimitedUntil - now();
                if (remainingWait > 0) {
                    notifyListeners(listeners, {
                        phase: 'rate_limited',
                        retryAt: userState.rateLimitedUntil,
                        statusMessage: `Rate limited — retrying in ${formatDurationShort(remainingWait)}`
                    });
                    await sleep(remainingWait);
                }

                let cookieHeader = '';
                if (target.isDsfpOrigin) {
                    cookieHeader = await getSessionCookie();
                }

                notifyListeners(listeners, {
                    phase: 'downloading',
                    retryAt: null,
                    statusMessage: `Downloading ${target.filename}…`
                });

                recordRequestTimestamp(userState);
                const result = await performSingleAttempt(
                    target.downloadUrl,
                    destPath,
                    cookieHeader,
                    target.isDsfpOrigin,
                    (bytes, total) => {
                        const pct = total ? ` (${Math.min(100, Math.round((bytes / total) * 100))}%)` : '';
                        notifyListeners(listeners, {
                            phase: 'downloading',
                            retryAt: null,
                            bytesDownloaded: bytes,
                            totalBytes: total,
                            statusMessage: `Downloading ${target.filename}${pct}…`
                        });
                    }
                );

                if (result.ok) {
                    return { localPath: destPath, filename: target.filename, cached: false, bytesDownloaded: result.bytesDownloaded };
                }

                // 429 Too Many Requests — honor Retry-After and wait.
                if (result.status === 429) {
                    rateLimitAttempts += 1;
                    if (rateLimitAttempts > maxRateLimitRetries) {
                        const err = new Error('DSFP download rate limit exceeded after multiple retries — please wait and try again later');
                        err.status = 429;
                        throw err;
                    }
                    const waitMs = parseRetryAfterMs(result.headers['retry-after'], defaultRetryAfterMs, now());
                    userState.rateLimitedUntil = Math.max(userState.rateLimitedUntil, now() + waitMs);
                    notifyListeners(listeners, {
                        phase: 'rate_limited',
                        retryAt: userState.rateLimitedUntil,
                        statusMessage: `Rate limited (429) — retrying in ${formatDurationShort(waitMs)}`
                    });
                    continue;
                }

                // 503 Service Unavailable — transient Drupal rate-limit lock contention.
                if (result.status === 503) {
                    lockAttempts += 1;
                    if (lockAttempts > maxLockRetries) {
                        const err = new Error('DSFP download server temporarily unavailable (HTTP 503)');
                        err.status = 503;
                        throw err;
                    }
                    const backoffMs = lockRetryBaseMs * Math.pow(2, lockAttempts - 1);
                    notifyListeners(listeners, {
                        phase: 'rate_limited',
                        retryAt: now() + backoffMs,
                        statusMessage: `Server busy (503) — retrying in ${formatDurationShort(backoffMs)}`
                    });
                    await sleep(backoffMs);
                    continue;
                }

                // 401 / 403 / redirect to login — refresh Drupal session cookie ONCE, then fail clearly.
                const isRedirectToLogin = (result.status === 301 || result.status === 302 || result.status === 303) &&
                    String(result.headers.location || '').toLowerCase().includes('/user/login');
                if (result.status === 401 || result.status === 403 || isRedirectToLogin) {
                    if (target.isDsfpOrigin && !authRefreshed && typeof refreshSessionCookie === 'function') {
                        authRefreshed = true;
                        await refreshSessionCookie();
                        continue;
                    }
                    const err = new Error('DSFP rejected the session for file download — please sign in again');
                    err.status = 401;
                    throw err;
                }

                // Other 4xx/5xx — do NOT retry (invalid requests consume quota).
                const err = new Error(`DSFP download failed with HTTP ${result.status} for ${target.filename}`);
                err.status = result.status;
                throw err;
            }
        } finally {
            userState.activeDownload = null;
        }
    }

    /**
     * Ensure `rawUrl` is downloaded locally into `cacheDir` (or a custom `destPath`),
     * queuing per `userKey` and deduplicating concurrent or already-cached requests.
     */
    async function downloadFile({ rawUrl, userKey, onProgress, destPath: customDestPath }) {
        const target = normalizeDownloadTarget(rawUrl, normalizedBaseUrl);
        const destPath = customDestPath || resolveCachePath(target);

        // Fast path: already cached locally on disk.
        if (isCachedOnDisk(destPath)) {
            if (typeof onProgress === 'function') {
                onProgress({
                    phase: 'downloading',
                    statusMessage: `Using cached ${target.filename}`,
                    cached: true
                });
            }
            return { localPath: destPath, filename: target.filename, cached: true, target };
        }

        // Deduplicate concurrent in-flight downloads for the exact same destination.
        if (inFlight.has(destPath)) {
            const entry = inFlight.get(destPath);
            if (typeof onProgress === 'function') {
                entry.listeners.add(onProgress);
                onProgress({
                    phase: 'queued_download',
                    statusMessage: `Waiting for in-progress download of ${target.filename}…`
                });
            }
            try {
                const res = await entry.promise;
                return { ...res, target };
            } finally {
                if (typeof onProgress === 'function') entry.listeners.delete(onProgress);
            }
        }

        const listeners = new Set();
        if (typeof onProgress === 'function') listeners.add(onProgress);

        const userState = getUserState(userKey);
        userState.queuedCount += 1;

        notifyListeners(listeners, {
            phase: 'queued_download',
            statusMessage: userState.activeDownload
                ? `Queued for download (${userState.queuedCount} waiting)…`
                : `Preparing download of ${target.filename}…`
        });

        // Chain onto the user's serialized queue so only 1 download runs at a time per user.
        const runPromise = userState.tail
            .catch(() => {})
            .then(() => executeQueuedDownload(userKey, target, destPath, listeners))
            .finally(() => {
                userState.queuedCount = Math.max(0, userState.queuedCount - 1);
                inFlight.delete(destPath);
            });

        userState.tail = runPromise.catch(() => {});
        inFlight.set(destPath, { promise: runPromise, listeners });

        const res = await runPromise;
        return { ...res, target };
    }

    function getStatus(userKey) {
        if (userKey != null) {
            const st = getUserState(userKey);
            const cutoff = now() - 3600_000;
            const recentCount = st.recentRequests.filter(ts => ts >= cutoff).length;
            return {
                activeDownload: st.activeDownload,
                queuedCount: st.queuedCount,
                rateLimitedUntil: st.rateLimitedUntil > now() ? st.rateLimitedUntil : null,
                requestsLastHour: recentCount
            };
        }
        const summary = {};
        for (const [k, st] of userStates.entries()) {
            const cutoff = now() - 3600_000;
            summary[k] = {
                activeDownload: st.activeDownload,
                queuedCount: st.queuedCount,
                rateLimitedUntil: st.rateLimitedUntil > now() ? st.rateLimitedUntil : null,
                requestsLastHour: st.recentRequests.filter(ts => ts >= cutoff).length
            };
        }
        return summary;
    }

    return {
        downloadFile,
        getStatus,
        resolveCachePath
    };
}

module.exports = {
    validateWebformRelativePath,
    encodeWebformPath,
    extractMzmlFilename,
    normalizeDownloadTarget,
    selectFullscanUrlFromFilesRow,
    parseRetryAfterMs,
    createDsfpDownloadManager
};
