'use strict';

const fs = require('fs');
const path = require('path');
const { execFile } = require('child_process');

/**
 * Parse a git tag such as `v0.8`, `v0.85.0-beta`, `v1.2.3-rc.1`, or `1.0.0`.
 * Returns null if the tag does not look like a version tag.
 */
function parseVersionTag(tag) {
    if (!tag || typeof tag !== 'string') return null;
    const trimmed = tag.trim();
    const match = /^[vV]?(\d+)(?:\.(\d+))?(?:\.(\d+))?(?:-([0-9A-Za-z.-]+))?$/.exec(trimmed);
    if (!match) return null;
    return {
        raw: trimmed,
        major: parseInt(match[1], 10),
        minor: match[2] !== undefined ? parseInt(match[2], 10) : 0,
        patch: match[3] !== undefined ? parseInt(match[3], 10) : 0,
        prerelease: match[4] ? match[4].split('.') : []
    };
}

/**
 * Compare two version tag strings using SemVer precedence.
 * Returns > 0 if a > b, < 0 if a < b, 0 if equal.
 */
function compareVersionTags(a, b) {
    const pa = typeof a === 'string' ? parseVersionTag(a) : a;
    const pb = typeof b === 'string' ? parseVersionTag(b) : b;
    if (!pa && !pb) return 0;
    if (!pa) return -1;
    if (!pb) return 1;

    if (pa.major !== pb.major) return pa.major - pb.major;
    if (pa.minor !== pb.minor) return pa.minor - pb.minor;
    if (pa.patch !== pb.patch) return pa.patch - pb.patch;

    const aPre = pa.prerelease;
    const bPre = pb.prerelease;
    if (aPre.length === 0 && bPre.length === 0) return 0;
    if (aPre.length === 0) return 1;
    if (bPre.length === 0) return -1;

    const len = Math.max(aPre.length, bPre.length);
    for (let i = 0; i < len; i++) {
        if (i >= aPre.length) return -1;
        if (i >= bPre.length) return 1;
        const ai = aPre[i];
        const bi = bPre[i];
        if (ai === bi) continue;
        const aNum = /^\d+$/.test(ai);
        const bNum = /^\d+$/.test(bi);
        if (aNum && bNum) return parseInt(ai, 10) - parseInt(bi, 10);
        if (aNum) return -1;
        if (bNum) return 1;
        return ai < bi ? -1 : 1;
    }
    return 0;
}

/**
 * Pick the highest version tag from an array of tag names.
 */
function pickLatestTag(tags) {
    let best = null;
    for (const tag of tags || []) {
        const parsed = parseVersionTag(tag);
        if (!parsed) continue;
        if (!best || compareVersionTags(parsed, best) > 0) {
            best = parsed;
        }
    }
    return best ? best.raw : null;
}

/**
 * Parse `git ls-remote --tags --refs origin` output into a Map<tagName, sha>.
 */
function parseLsRemoteTags(stdout) {
    const map = new Map();
    for (const line of String(stdout || '').split(/\r?\n/)) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        const parts = trimmed.split(/\s+/);
        if (parts.length < 2) continue;
        const [sha, ref] = parts;
        if (ref.startsWith('refs/tags/')) {
            const tagName = ref.slice('refs/tags/'.length);
            if (!tagName.endsWith('^{}')) {
                map.set(tagName, sha);
            }
        }
    }
    return map;
}

/**
 * Normalize a git remote URL (SSH or HTTPS) to a browsable HTTPS repository URL.
 */
function normalizeRepoWebUrl(remoteUrl) {
    if (!remoteUrl || typeof remoteUrl !== 'string') return null;
    let url = remoteUrl.trim();
    const sshMatch = /^git@([^:]+):(.+?)(?:\.git)?$/.exec(url);
    if (sshMatch) {
        return `https://${sshMatch[1]}/${sshMatch[2]}`;
    }
    if (/^https?:\/\//i.test(url)) {
        return url.replace(/\.git$/i, '').replace(/\/+$/, '');
    }
    return null;
}

/**
 * Given a list of changed file paths between two commits, identify which
 * Docker Compose services need an image rebuild vs. a simple container restart.
 */
function classifyChangedServices(changedFiles) {
    const rebuild = new Set();
    const restart = new Set();

    for (const rawFile of changedFiles || []) {
        const f = String(rawFile).replace(/\\/g, '/');
        if (f === 'status-dashboard/Dockerfile' || f.startsWith('status-dashboard/package')) {
            rebuild.add('status-dashboard');
        } else if (f.startsWith('status-dashboard/')) {
            restart.add('status-dashboard');
        } else if (f.startsWith('models/parse/')) {
            rebuild.add('models-parse');
        } else if (f.startsWith('models/componentize/')) {
            rebuild.add('models-componentize');
        } else if (f.startsWith('models/jsoncreate/')) {
            rebuild.add('models-jsoncreate');
        } else if (f.startsWith('models/genform/')) {
            rebuild.add('models-genform');
        } else if (f.startsWith('models/semiquantification/')) {
            rebuild.add('models-semiquantification');
        } else if (f.startsWith('models/spectral-similarity/')) {
            rebuild.add('models-spectral-similarity');
        } else if (f === 'models/screening-service/Dockerfile' || f === 'models/screening-service/requirements.txt') {
            rebuild.add('models-screening-service');
        } else if (f.startsWith('models/screening-service/')) {
            restart.add('models-screening-service');
        } else if (f.startsWith('data-loader/')) {
            rebuild.add('data-loader');
        }
    }

    for (const svc of rebuild) {
        restart.delete(svc);
    }

    return {
        rebuildServices: Array.from(rebuild),
        restartServices: Array.from(restart)
    };
}

function defaultExecGit(repoPath, args, timeoutMs = 30_000) {
    return new Promise((resolve, reject) => {
        const fullArgs = [
            '-C', repoPath,
            '-c', `safe.directory=${repoPath}`,
            '-c', 'core.fileMode=false',
            ...args
        ];
        execFile('git', fullArgs, {
            timeout: timeoutMs,
            maxBuffer: 10 * 1024 * 1024,
            env: {
                ...process.env,
                GIT_TERMINAL_PROMPT: '0'
            }
        }, (err, stdout, stderr) => {
            if (err) {
                const detail = (stderr || stdout || err.message || '').trim();
                const wrapped = new Error(detail || `git ${args[0]} failed`);
                wrapped.code = err.code;
                wrapped.stderr = stderr;
                wrapped.stdout = stdout;
                return reject(wrapped);
            }
            resolve({ stdout: String(stdout || ''), stderr: String(stderr || '') });
        });
    });
}

function createDsfpUpdater({
    repoPath,
    execGit = defaultExecGit,
    cacheTtlMs = 10 * 60 * 1000,
    now = () => Date.now()
}) {
    let cachedCheck = null;
    let cachedAt = 0;
    let updateInProgress = false;

    function hasGitRepo() {
        try {
            return fs.existsSync(path.join(repoPath, '.git'));
        } catch {
            return false;
        }
    }

    async function getLocalState() {
        const headRes = await execGit(repoPath, ['rev-parse', 'HEAD']);
        const headCommit = headRes.stdout.trim();
        const shortCommit = headCommit.slice(0, 7);

        let branch = '';
        try {
            const bRes = await execGit(repoPath, ['branch', '--show-current']);
            branch = bRes.stdout.trim();
        } catch { /* detached */ }

        let currentTag = null;
        try {
            const exactRes = await execGit(repoPath, ['tag', '--points-at', 'HEAD']);
            const exactTags = exactRes.stdout.split(/\r?\n/).map(s => s.trim()).filter(Boolean);
            currentTag = pickLatestTag(exactTags);
        } catch { /* ignore */ }

        let isExactTag = Boolean(currentTag);
        if (!currentTag) {
            try {
                const descRes = await execGit(repoPath, ['describe', '--tags', '--abbrev=0']);
                currentTag = descRes.stdout.trim() || null;
            } catch { /* no reachable tags */ }
        }

        let repoWebUrl = null;
        try {
            const remoteRes = await execGit(repoPath, ['remote', 'get-url', 'origin']);
            repoWebUrl = normalizeRepoWebUrl(remoteRes.stdout.trim());
        } catch { /* ignore */ }

        return { headCommit, shortCommit, branch, currentTag, isExactTag, repoWebUrl };
    }

    async function checkForUpdate({ force = false } = {}) {
        if (!force && cachedCheck && (now() - cachedAt) < cacheTtlMs) {
            return cachedCheck;
        }

        if (!hasGitRepo()) {
            const result = {
                gitAvailable: false,
                currentVersion: null,
                latestVersion: null,
                updateAvailable: false,
                error: 'Git repository is not mounted in the dashboard container.'
            };
            cachedCheck = result;
            cachedAt = now();
            return result;
        }

        const local = await getLocalState();

        let remoteTagMap;
        try {
            const lsRes = await execGit(repoPath, ['ls-remote', '--tags', '--refs', 'origin'], 20_000);
            remoteTagMap = parseLsRemoteTags(lsRes.stdout);
        } catch (err) {
            return {
                gitAvailable: true,
                currentVersion: local.currentTag || local.shortCommit,
                currentTag: local.currentTag,
                currentCommit: local.shortCommit,
                branch: local.branch || null,
                latestVersion: null,
                updateAvailable: false,
                repoWebUrl: local.repoWebUrl,
                checkedAt: now(),
                error: `Could not check remote tags: ${err.message}`
            };
        }

        const latestTag = pickLatestTag(Array.from(remoteTagMap.keys()));
        const latestCommit = latestTag ? remoteTagMap.get(latestTag) : null;

        let updateAvailable = false;
        if (latestTag) {
            if (latestCommit && latestCommit === local.headCommit) {
                updateAvailable = false;
            } else if (local.currentTag) {
                updateAvailable = compareVersionTags(latestTag, local.currentTag) > 0;
            } else {
                updateAvailable = true;
            }
        }

        const releaseUrl = (local.repoWebUrl && latestTag)
            ? `${local.repoWebUrl}/releases/tag/${encodeURIComponent(latestTag)}`
            : null;

        const result = {
            gitAvailable: true,
            currentVersion: local.currentTag || local.shortCommit,
            currentTag: local.currentTag,
            currentCommit: local.shortCommit,
            isExactTag: local.isExactTag,
            branch: local.branch || null,
            latestVersion: latestTag,
            latestCommit: latestCommit ? latestCommit.slice(0, 7) : null,
            updateAvailable,
            repoWebUrl: local.repoWebUrl,
            releaseUrl,
            checkedAt: now()
        };

        cachedCheck = result;
        cachedAt = now();
        return result;
    }

    /**
     * Safely update the repository to the latest git tag without touching
     * untracked or ignored user data (`data/`, `temp-uploads/`, `.env`) or
     * Docker volumes (`esdata`, `appdata`).
     */
    async function applyUpdate({ targetTag: requestedTag } = {}) {
        if (updateInProgress) {
            const err = new Error('An update is already in progress.');
            err.status = 409;
            throw err;
        }
        if (!hasGitRepo()) {
            const err = new Error('Git repository is not mounted in the dashboard container.');
            err.status = 400;
            throw err;
        }

        updateInProgress = true;
        try {
            const before = await getLocalState();

            // Fetch remote tags & branches without pruning or cleaning user files.
            await execGit(repoPath, ['fetch', 'origin', '--tags', '--force'], 60_000);

            const localTagsRes = await execGit(repoPath, ['tag', '--list']);
            const allTags = localTagsRes.stdout.split(/\r?\n/).map(s => s.trim()).filter(Boolean);

            const targetTag = requestedTag && allTags.includes(requestedTag)
                ? requestedTag
                : pickLatestTag(allTags);

            if (!targetTag) {
                throw new Error('No version tags found in repository.');
            }

            // Preserve any local modifications to tracked files (never touches untracked/ignored data).
            const statusRes = await execGit(repoPath, ['status', '--porcelain', '--untracked-files=no']);
            const hasTrackedChanges = Boolean(statusRes.stdout.trim());
            let stashed = false;
            let stashMessage = null;
            if (hasTrackedChanges) {
                stashMessage = `dsfp-auto-update-backup-${new Date(now()).toISOString()}`;
                await execGit(repoPath, ['stash', 'push', '-m', stashMessage]);
                stashed = true;
            }

            // Compute changed files before switching so we know which services need restart/rebuild.
            let changedFiles = [];
            try {
                const diffRes = await execGit(repoPath, ['diff', '--name-only', before.headCommit, targetTag]);
                changedFiles = diffRes.stdout.split(/\r?\n/).map(s => s.trim()).filter(Boolean);
            } catch { /* ignore diff error */ }

            // Prefer fast-forwarding the current branch when possible; otherwise checkout the tag cleanly.
            let checkoutMode = 'tag';
            if (before.branch) {
                try {
                    await execGit(repoPath, ['merge', '--ff-only', targetTag]);
                    checkoutMode = 'ff-branch';
                } catch {
                    await execGit(repoPath, ['checkout', '--detach', targetTag]);
                    checkoutMode = 'detached-tag';
                }
            } else {
                await execGit(repoPath, ['checkout', '--detach', targetTag]);
                checkoutMode = 'detached-tag';
            }

            const after = await getLocalState();
            const { rebuildServices, restartServices } = classifyChangedServices(changedFiles);

            // Invalidate version cache so subsequent checks report the new version.
            cachedCheck = null;
            cachedAt = 0;

            return {
                previousVersion: before.currentTag || before.shortCommit,
                newVersion: targetTag,
                previousCommit: before.shortCommit,
                newCommit: after.shortCommit,
                checkoutMode,
                stashed,
                stashMessage,
                changedFilesCount: changedFiles.length,
                rebuildServices,
                restartServices
            };
        } finally {
            updateInProgress = false;
        }
    }

    return {
        checkForUpdate,
        applyUpdate,
        isUpdating: () => updateInProgress
    };
}

module.exports = {
    parseVersionTag,
    compareVersionTags,
    pickLatestTag,
    parseLsRemoteTags,
    normalizeRepoWebUrl,
    classifyChangedServices,
    createDsfpUpdater
};
