'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Readable } = require('node:stream');

const {
    validateWebformRelativePath,
    extractMzmlFilename,
    normalizeDownloadTarget,
    selectFullscanUrlFromFilesRow,
    parseRetryAfterMs,
    createDsfpDownloadManager
} = require('./dsfp-download-manager');

function makeTempDir() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'dsfp-dl-test-'));
}

function makeStream(content) {
    return Readable.from([Buffer.from(content)]);
}

test('normalizeDownloadTarget handles /file_download, s3://webform, legacy S3, and traversal', () => {
    const base = 'https://dsfp.norman-data.eu';

    const t1 = normalizeDownloadTarget('https://dsfp.norman-data.eu/file_download?file=sample/37/sample_33801.mzML', base);
    assert.equal(t1.downloadUrl, 'https://dsfp.norman-data.eu/file_download?file=sample/37/sample_33801.mzML');
    assert.equal(t1.relativePath, 'sample/37/sample_33801.mzML');
    assert.equal(t1.filename, 'sample_33801.mzML');
    assert.equal(t1.isDsfpOrigin, true);

    const t2 = normalizeDownloadTarget('/file_download?file=sample%2F37%2FWater%20WAX%2001.mzML', base);
    assert.equal(t2.downloadUrl, 'https://dsfp.norman-data.eu/file_download?file=sample/37/Water%20WAX%2001.mzML');
    assert.equal(t2.filename, 'Water WAX 01.mzML');
    assert.equal(t2.isDsfpOrigin, true);

    const t3 = normalizeDownloadTarget('s3://webform/sample/37/sample_33801.mzML', base);
    assert.equal(t3.downloadUrl, 'https://dsfp.norman-data.eu/file_download?file=sample/37/sample_33801.mzML');
    assert.equal(t3.filename, 'sample_33801.mzML');

    const t4 = normalizeDownloadTarget('https://files.dsfp.norman-data.eu/webform/sample/37/sample_33801.mzML?VersionId=abc123', base);
    assert.equal(t4.downloadUrl, 'https://dsfp.norman-data.eu/file_download?file=sample/37/sample_33801.mzML');
    assert.equal(t4.filename, 'sample_33801.mzML');
    assert.equal(t4.isDsfpOrigin, true);

    const t5 = normalizeDownloadTarget('https://dsfp.norman-data.eu/file_download/standard/23980', base);
    assert.equal(t5.downloadUrl, 'https://dsfp.norman-data.eu/file_download/standard/23980');
    assert.equal(t5.filename, '23980-standard.json');
    assert.equal(t5.isDsfpOrigin, true);

    const ext = normalizeDownloadTarget('https://example.com/other/file.mzML', base);
    assert.equal(ext.isDsfpOrigin, false);

    assert.throws(() => validateWebformRelativePath('../etc/passwd'));
    assert.throws(() => validateWebformRelativePath('sample/../secret.mzML'));
    assert.throws(() => validateWebformRelativePath('/leading/slash.mzML'));
    assert.throws(() => validateWebformRelativePath('sample\\win.mzML'));
});

test('extractMzmlFilename extracts bare filename across URL formats', () => {
    assert.equal(extractMzmlFilename('https://dsfp.norman-data.eu/file_download?file=sample%2F37%2Ffoo.mzML'), 'foo.mzML');
    assert.equal(extractMzmlFilename('https://files.dsfp.norman-data.eu/webform/sample/37/foo.mzML?VersionId=1'), 'foo.mzML');
});

test('selectFullscanUrlFromFilesRow matches runtime.R fallback order', () => {
    assert.equal(
        selectFullscanUrlFromFilesRow({
            data_fullscan: 'https://dsfp.norman-data.eu/file_download?file=sample/1/fs.mzML',
            data_dependent: 'https://dsfp.norman-data.eu/file_download?file=sample/1/dd.mzML'
        }),
        'https://dsfp.norman-data.eu/file_download?file=sample/1/fs.mzML'
    );

    assert.equal(
        selectFullscanUrlFromFilesRow({
            data_fullscan: 'NA',
            data_dependent: 'https://dsfp.norman-data.eu/file_download?file=sample/1/dd.mzML'
        }),
        'https://dsfp.norman-data.eu/file_download?file=sample/1/dd.mzML'
    );

    assert.equal(
        selectFullscanUrlFromFilesRow({
            data_fullscan: '',
            data_dependent: '',
            files_per_collision_channel: '40\n:https://dsfp.norman-data.eu/file_download?file=sample/1/ce40.mzML\n10\nhttps://dsfp.norman-data.eu/file_download?file=sample/1/ce10.mzML'
        }),
        'https://dsfp.norman-data.eu/file_download?file=sample/1/ce10.mzML'
    );

    assert.equal(
        selectFullscanUrlFromFilesRow({
            data_fullscan: '',
            data_dependent: '',
            files_per_collision_channel: '',
            data_independent: '/file_download?file=sample/1/dia.mzML'
        }),
        '/file_download?file=sample/1/dia.mzML'
    );
});

test('parseRetryAfterMs handles integer seconds, HTTP-date, and fallback', () => {
    assert.equal(parseRetryAfterMs('120', 60_000, 1_000_000), 120_000);
    const futureDate = new Date(1_000_000 + 45_000).toUTCString();
    assert.equal(parseRetryAfterMs(futureDate, 60_000, 1_000_000), 45_000);
    assert.equal(parseRetryAfterMs(undefined, 60_000, 1_000_000), 60_000);
});

test('downloadFile authenticates with Cookie, caches on disk, and deduplicates in-flight requests', async () => {
    const tmpDir = makeTempDir();
    try {
        let calls = 0;
        let seenCookie = null;
        const httpClient = {
            async get(url, opts) {
                calls++;
                seenCookie = opts.headers.Cookie;
                await new Promise(r => setTimeout(r, 25));
                const payload = 'MZML-DATA-CONTENT';
                return {
                    status: 200,
                    headers: {
                        'content-type': 'application/octet-stream',
                        'content-length': String(Buffer.byteLength(payload))
                    },
                    data: makeStream(payload)
                };
            }
        };

        const mgr = createDsfpDownloadManager({
            baseUrl: 'https://dsfp.norman-data.eu',
            cacheDir: tmpDir,
            getSessionCookie: async () => 'SSESS123=abc',
            httpClient
        });

        const url = 'https://dsfp.norman-data.eu/file_download?file=sample/37/a.mzML';
        const [r1, r2] = await Promise.all([
            mgr.downloadFile({ rawUrl: url, userKey: 'u1' }),
            mgr.downloadFile({ rawUrl: url, userKey: 'u1' })
        ]);

        assert.equal(calls, 1, 'concurrent requests for same file should coalesce to 1 HTTP call');
        assert.equal(seenCookie, 'SSESS123=abc');
        assert.equal(r1.localPath, r2.localPath);
        assert.equal(fs.readFileSync(r1.localPath, 'utf8'), 'MZML-DATA-CONTENT');

        // Second call should hit disk cache with zero network requests.
        const r3 = await mgr.downloadFile({ rawUrl: url, userKey: 'u1' });
        assert.equal(calls, 1);
        assert.equal(r3.cached, true);
    } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
    }
});

test('downloadFile serializes per user and honors 429 Retry-After and 503 lock contention', async () => {
    const tmpDir = makeTempDir();
    try {
        let nowMs = 1_000_000;
        const sleeps = [];
        let attempt = 0;
        let active = 0;
        let maxActive = 0;

        const httpClient = {
            async get() {
                attempt++;
                active++;
                maxActive = Math.max(maxActive, active);
                await new Promise(r => setTimeout(r, 15));
                active--;

                if (attempt === 1) {
                    return { status: 429, headers: { 'retry-after': '30' }, data: makeStream('') };
                }
                if (attempt === 2) {
                    return { status: 503, headers: {}, data: makeStream('') };
                }
                const payload = `FILE-${attempt}`;
                return {
                    status: 200,
                    headers: { 'content-type': 'application/octet-stream', 'content-length': String(payload.length) },
                    data: makeStream(payload)
                };
            }
        };

        const mgr = createDsfpDownloadManager({
            baseUrl: 'https://dsfp.norman-data.eu',
            cacheDir: tmpDir,
            getSessionCookie: async () => 'SSESS123=abc',
            httpClient,
            now: () => nowMs,
            sleep: async (ms) => { sleeps.push(ms); nowMs += ms; },
            lockRetryBaseMs: 2000
        });

        const phases = [];
        const [a, b] = await Promise.all([
            mgr.downloadFile({
                rawUrl: '/file_download?file=sample/1/first.mzML',
                userKey: 'u1',
                onProgress: e => phases.push(e.phase)
            }),
            mgr.downloadFile({
                rawUrl: '/file_download?file=sample/1/second.mzML',
                userKey: 'u1'
            })
        ]);

        assert.equal(maxActive, 1, 'downloads for the same user must run serially');
        assert.ok(phases.includes('rate_limited'));
        assert.deepEqual(sleeps, [30_000, 2_000]);
        assert.equal(fs.readFileSync(a.localPath, 'utf8'), 'FILE-3');
        assert.equal(fs.readFileSync(b.localPath, 'utf8'), 'FILE-4');
    } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
    }
});

test('downloadFile refreshes session cookie once on 401/HTML login page and rejects truncated streams', async () => {
    const tmpDir = makeTempDir();
    try {
        let cookie = 'SSESS=expired';
        let refreshes = 0;
        let calls = 0;

        const httpClient = {
            async get(_url, opts) {
                calls++;
                if (opts.headers.Cookie === 'SSESS=expired') {
                    return {
                        status: 200,
                        headers: { 'content-type': 'text/html; charset=UTF-8' },
                        data: makeStream('<html>Login</html>')
                    };
                }
                if (calls === 2) {
                    // Valid auth, valid payload
                    return {
                        status: 200,
                        headers: { 'content-type': 'application/octet-stream', 'content-length': '4' },
                        data: makeStream('GOOD')
                    };
                }
                // Truncated transfer: Content-Length 100 but only 5 bytes sent
                return {
                    status: 200,
                    headers: { 'content-type': 'application/octet-stream', 'content-length': '100' },
                    data: makeStream('SHORT')
                };
            }
        };

        const mgr = createDsfpDownloadManager({
            baseUrl: 'https://dsfp.norman-data.eu',
            cacheDir: tmpDir,
            getSessionCookie: async () => cookie,
            refreshSessionCookie: async () => { refreshes++; cookie = 'SSESS=fresh'; return cookie; },
            httpClient
        });

        const res = await mgr.downloadFile({ rawUrl: '/file_download?file=sample/1/ok.mzML', userKey: 'u1' });
        assert.equal(refreshes, 1);
        assert.equal(fs.readFileSync(res.localPath, 'utf8'), 'GOOD');

        await assert.rejects(
            () => mgr.downloadFile({ rawUrl: '/file_download?file=sample/1/trunc.mzML', userKey: 'u1' }),
            /Incomplete download/
        );
        // Ensure no partial file was left behind as the final cache target
        assert.equal(fs.existsSync(path.join(tmpDir, 'sample', '1', 'trunc.mzML')), false);
    } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
    }
});
