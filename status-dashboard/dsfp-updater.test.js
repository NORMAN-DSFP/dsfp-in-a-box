'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const {
    parseVersionTag,
    compareVersionTags,
    pickLatestTag,
    parseLsRemoteTags,
    normalizeRepoWebUrl,
    classifyChangedServices,
    createDsfpUpdater
} = require('./dsfp-updater');

test('compareVersionTags & pickLatestTag handle SemVer and prerelease tags', () => {
    assert.ok(compareVersionTags('v0.85.0-beta', 'v0.8') > 0);
    assert.ok(compareVersionTags('v0.85.0', 'v0.85.0-beta') > 0);
    assert.ok(compareVersionTags('v1.0.0-rc.2', 'v1.0.0-rc.1') > 0);
    assert.equal(compareVersionTags('v0.8.0', '0.8'), 0);
    assert.equal(parseVersionTag('not-a-tag'), null);

    assert.equal(
        pickLatestTag(['v0.8', 'v0.85.0-beta', 'v0.85.0', 'random-tag', 'v0.9.1']),
        'v0.85.0'
    );
});

test('parseLsRemoteTags & normalizeRepoWebUrl parse git output', () => {
    const out = [
        '1111111111111111111111111111111111111111\trefs/tags/v0.8',
        '2222222222222222222222222222222222222222\trefs/tags/v0.85.0-beta',
        '3333333333333333333333333333333333333333\trefs/tags/v0.86.0'
    ].join('\n');
    const map = parseLsRemoteTags(out);
    assert.equal(map.get('v0.86.0'), '3333333333333333333333333333333333333333');
    assert.equal(map.size, 3);

    assert.equal(
        normalizeRepoWebUrl('https://github.com/NORMAN-DSFP/dsfp-in-a-box.git'),
        'https://github.com/NORMAN-DSFP/dsfp-in-a-box'
    );
    assert.equal(
        normalizeRepoWebUrl('git@github.com:NORMAN-DSFP/dsfp-in-a-box.git'),
        'https://github.com/NORMAN-DSFP/dsfp-in-a-box'
    );
});

test('classifyChangedServices distinguishes restart vs rebuild services', () => {
    const r1 = classifyChangedServices(['status-dashboard/public/index.html', 'status-dashboard/server.js']);
    assert.deepEqual(r1.rebuildServices, []);
    assert.deepEqual(r1.restartServices, ['status-dashboard']);

    const r2 = classifyChangedServices(['status-dashboard/Dockerfile', 'models/parse/runtime.R']);
    assert.deepEqual(r2.rebuildServices.sort(), ['models-parse', 'status-dashboard']);
    assert.deepEqual(r2.restartServices, []);
});

test('checkForUpdate detects newer remote tag and caches result', async () => {
    const tmpRepo = fs.mkdtempSync(path.join(os.tmpdir(), 'dsfp-upd-'));
    fs.mkdirSync(path.join(tmpRepo, '.git'));
    try {
        let lsRemoteCalls = 0;
        const execGit = async (_repo, args) => {
            const cmd = args.join(' ');
            if (cmd === 'rev-parse HEAD') return { stdout: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n' };
            if (cmd === 'branch --show-current') return { stdout: 'main\n' };
            if (cmd === 'tag --points-at HEAD') return { stdout: 'v0.85.0-beta\n' };
            if (cmd === 'remote get-url origin') return { stdout: 'https://github.com/NORMAN-DSFP/dsfp-in-a-box.git\n' };
            if (cmd === 'ls-remote --tags --refs origin') {
                lsRemoteCalls++;
                return {
                    stdout: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\trefs/tags/v0.85.0-beta\n' +
                        'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\trefs/tags/v0.86.0\n'
                };
            }
            throw new Error(`Unexpected git call: ${cmd}`);
        };

        const updater = createDsfpUpdater({ repoPath: tmpRepo, execGit });
        const res1 = await updater.checkForUpdate();
        assert.equal(res1.updateAvailable, true);
        assert.equal(res1.currentVersion, 'v0.85.0-beta');
        assert.equal(res1.latestVersion, 'v0.86.0');
        assert.equal(res1.releaseUrl, 'https://github.com/NORMAN-DSFP/dsfp-in-a-box/releases/tag/v0.86.0');

        // Cached second call should not re-run ls-remote
        await updater.checkForUpdate();
        assert.equal(lsRemoteCalls, 1);
    } finally {
        fs.rmSync(tmpRepo, { recursive: true, force: true });
    }
});

test('applyUpdate stashes only tracked changes and never runs git clean', async () => {
    const tmpRepo = fs.mkdtempSync(path.join(os.tmpdir(), 'dsfp-upd-apply-'));
    fs.mkdirSync(path.join(tmpRepo, '.git'));
    try {
        const calls = [];
        let head = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
        const execGit = async (_repo, args) => {
            const cmd = args.join(' ');
            calls.push(cmd);
            if (cmd === 'rev-parse HEAD') return { stdout: `${head}\n` };
            if (cmd === 'branch --show-current') return { stdout: 'main\n' };
            if (cmd === 'tag --points-at HEAD') return { stdout: head.startsWith('a') ? 'v0.85.0-beta\n' : 'v0.86.0\n' };
            if (cmd === 'remote get-url origin') return { stdout: 'https://github.com/NORMAN-DSFP/dsfp-in-a-box.git\n' };
            if (cmd === 'fetch origin --tags --force') return { stdout: '' };
            if (cmd === 'tag --list') return { stdout: 'v0.8\nv0.85.0-beta\nv0.86.0\n' };
            if (cmd === 'status --porcelain --untracked-files=no') return { stdout: ' M status-dashboard/server.js\n' };
            if (cmd.startsWith('stash push -m ')) return { stdout: 'Saved working directory\n' };
            if (cmd.startsWith('diff --name-only ')) return { stdout: 'status-dashboard/public/index.html\n' };
            if (cmd === 'merge --ff-only v0.86.0') {
                head = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
                return { stdout: 'Fast-forward\n' };
            }
            throw new Error(`Unexpected git call: ${cmd}`);
        };

        const updater = createDsfpUpdater({ repoPath: tmpRepo, execGit });
        const result = await updater.applyUpdate({ targetTag: 'v0.86.0' });

        assert.equal(result.newVersion, 'v0.86.0');
        assert.equal(result.stashed, true);
        assert.equal(result.checkoutMode, 'ff-branch');
        assert.deepEqual(result.restartServices, ['status-dashboard']);
        assert.ok(calls.every(c => !c.includes('clean')), 'must never run git clean');
        assert.ok(calls.every(c => !c.includes(' -u') && !c.includes('--include-untracked')), 'must never stash untracked files');
    } finally {
        fs.rmSync(tmpRepo, { recursive: true, force: true });
    }
});
