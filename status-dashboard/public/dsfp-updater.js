/* ===========================================================================
 * DSFP in-a-box version check & safe in-place updater UI.
 * ---------------------------------------------------------------------------
 * Queries GET /api/system/version on load. When a newer git tag is available
 * on the remote repository, renders a clickable update banner under the shared
 * header. Clicking it opens a confirmation modal that safely updates the repo
 * via POST /api/system/update without touching user data or Docker volumes.
 * ======================================================================== */
(function () {
    'use strict';

    const VERSION_URL = '/api/system/version';
    const UPDATE_URL = '/api/system/update';

    const state = {
        info: null,
        modalEl: null,
        booted: false,
        updating: false
    };

    function escHtml(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function injectStyles() {
        if (document.getElementById('dsfp-updater-styles')) return;
        const css = `
        #dsfp-update-banner {
            background: linear-gradient(90deg, #0b5d8f, #1378b5);
            color: #ffffff;
            border-bottom: 1px solid rgba(255, 255, 255, 0.18);
            padding: 0.5rem 2rem;
            font-size: 0.88rem;
            display: none;
            align-items: center;
            justify-content: center;
            gap: 0.65rem;
            cursor: pointer;
            transition: background 0.15s ease;
        }
        #dsfp-update-banner.visible { display: flex; }
        #dsfp-update-banner:hover { background: linear-gradient(90deg, #094d77, #0f669b); }
        #dsfp-update-banner svg, #dsfp-update-banner i {
            width: 16px; height: 16px; color: #fff; stroke: currentColor; flex-shrink: 0;
        }
        #dsfp-update-banner .dsfp-update-cta {
            background: rgba(255, 255, 255, 0.18);
            border: 1px solid rgba(255, 255, 255, 0.35);
            color: #ffffff;
            padding: 0.18rem 0.65rem;
            border-radius: 999px;
            font-size: 0.8rem;
            font-weight: 600;
            margin-left: 0.25rem;
        }

        .dsfp-upd-backdrop {
            position: fixed; inset: 0; background: rgba(15, 30, 45, 0.55);
            display: none; align-items: center; justify-content: center;
            z-index: 1050; padding: 1rem;
        }
        .dsfp-upd-modal {
            background: #ffffff; border-radius: 8px; width: 100%; max-width: 520px;
            box-shadow: 0 20px 50px rgba(0, 0, 0, 0.3); overflow: hidden;
            font-family: 'Rubik', sans-serif; color: #2c3e50;
        }
        .dsfp-upd-header {
            background: #076196; color: #ffffff; --tblr-heading-color: #ffffff;
            padding: 0.9rem 1.2rem; display: flex; justify-content: space-between; align-items: center;
        }
        .dsfp-upd-header h3 {
            margin: 0; font-size: 1.05rem; font-weight: 500; color: #ffffff;
            display: flex; align-items: center; gap: 0.5rem;
        }
        .dsfp-upd-header svg, .dsfp-upd-header i {
            width: 18px; height: 18px; color: inherit; stroke: currentColor;
        }
        .dsfp-upd-close {
            background: transparent; color: #ffffff; border: 0;
            font-size: 1.4rem; line-height: 1; cursor: pointer; padding: 0 0.3rem;
        }
        .dsfp-upd-body { padding: 1.15rem 1.25rem 1.25rem; font-size: 0.9rem; line-height: 1.55; }
        .dsfp-upd-versions {
            display: flex; align-items: center; justify-content: center; gap: 0.75rem;
            background: #f5f8fb; border: 1px solid #dfe6ec; border-radius: 6px;
            padding: 0.7rem 1rem; margin-bottom: 1rem; font-family: 'Courier New', monospace;
            font-size: 0.95rem;
        }
        .dsfp-upd-ver-new { color: #1e8449; font-weight: 700; }
        .dsfp-upd-safe-box {
            background: #eafaf1; border-left: 4px solid #27ae60; color: #1d6f42;
            padding: 0.65rem 0.85rem; border-radius: 4px; font-size: 0.84rem; margin-bottom: 1rem;
        }
        .dsfp-upd-status {
            display: none; padding: 0.65rem 0.85rem; border-radius: 4px;
            font-size: 0.85rem; margin-bottom: 0.9rem; white-space: pre-wrap;
        }
        .dsfp-upd-status.info { display: block; background: #e8f4fd; color: #0b4f75; border-left: 4px solid #3498db; }
        .dsfp-upd-status.success { display: block; background: #d5f4e6; color: #1d6f42; border-left: 4px solid #27ae60; }
        .dsfp-upd-status.error { display: block; background: #fadbd8; color: #922b21; border-left: 4px solid #e74c3c; }
        .dsfp-upd-cmd {
            background: #1f2d3d; color: #2ecc71; padding: 0.55rem 0.75rem;
            border-radius: 4px; font-family: 'Courier New', monospace; font-size: 0.82rem;
            margin-top: 0.5rem; overflow-x: auto; user-select: all;
        }
        .dsfp-upd-footer {
            display: flex; justify-content: flex-end; gap: 0.5rem; margin-top: 0.75rem;
        }
        .dsfp-upd-btn {
            border: 0; border-radius: 4px; padding: 0.55rem 1rem;
            font-family: 'Rubik', sans-serif; font-size: 0.88rem; cursor: pointer;
            display: inline-flex; align-items: center; gap: 0.4rem; text-decoration: none;
        }
        .dsfp-upd-btn-primary { background: #27ae60; color: #ffffff; }
        .dsfp-upd-btn-primary:hover { background: #219150; }
        .dsfp-upd-btn-primary:disabled { background: #95c9ab; cursor: not-allowed; }
        .dsfp-upd-btn-ghost { background: #ecf0f1; color: #2c3e50; }
        .dsfp-upd-btn-ghost:hover { background: #dde4e6; }
        .dsfp-upd-btn svg, .dsfp-upd-btn i { width: 15px; height: 15px; stroke: currentColor; }
        `;
        const el = document.createElement('style');
        el.id = 'dsfp-updater-styles';
        el.textContent = css;
        document.head.appendChild(el);
    }

    function renderBanner() {
        const banner = document.getElementById('dsfp-update-banner');
        if (!banner) return;
        const info = state.info;
        if (!info || !info.updateAvailable || !info.latestVersion) {
            banner.classList.remove('visible');
            banner.innerHTML = '';
            return;
        }
        banner.innerHTML = `
            <i data-lucide="arrow-up-circle"></i>
            <span>A new version of <strong>DSFP in a Box</strong> is available:
                <strong>${escHtml(info.latestVersion)}</strong>
                (current: ${escHtml(info.currentVersion || 'unknown')})
            </span>
            <span class="dsfp-update-cta">Click to update</span>
        `;
        banner.classList.add('visible');
        banner.onclick = () => openUpdateModal();
        if (window.lucide) lucide.createIcons();
    }

    function buildModal() {
        if (state.modalEl) return state.modalEl;
        const el = document.createElement('div');
        el.id = 'dsfp-update-modal';
        el.className = 'dsfp-upd-backdrop';
        el.innerHTML = `
            <div class="dsfp-upd-modal" role="dialog" aria-labelledby="dsfp-upd-title" aria-modal="true">
                <div class="dsfp-upd-header">
                    <h3 id="dsfp-upd-title"><i data-lucide="download-cloud"></i> Update DSFP in a Box</h3>
                    <button type="button" class="dsfp-upd-close" aria-label="Close">&times;</button>
                </div>
                <div class="dsfp-upd-body">
                    <div class="dsfp-upd-versions" id="dsfp-upd-versions"></div>
                    <div class="dsfp-upd-safe-box">
                        <strong>Your data is safe:</strong> Updating only pulls the latest repository code.
                        Your local <code>data/</code> folder, <code>.env</code> settings, Elasticsearch index,
                        and DuckDB screening results will not be modified or deleted.
                    </div>
                    <div class="dsfp-upd-status" id="dsfp-upd-status"></div>
                    <div class="dsfp-upd-footer">
                        <a class="dsfp-upd-btn dsfp-upd-btn-ghost" id="dsfp-upd-release-link" target="_blank" rel="noopener" style="margin-right:auto; display:none;">
                            <i data-lucide="external-link"></i> View tag
                        </a>
                        <button type="button" class="dsfp-upd-btn dsfp-upd-btn-ghost" id="dsfp-upd-cancel">Cancel</button>
                        <button type="button" class="dsfp-upd-btn dsfp-upd-btn-primary" id="dsfp-upd-confirm">
                            <i data-lucide="download"></i> Update now
                        </button>
                    </div>
                </div>
            </div>
        `;
        document.body.appendChild(el);

        el.addEventListener('click', (e) => { if (e.target === el && !state.updating) closeModal(); });
        el.querySelector('.dsfp-upd-close').addEventListener('click', () => { if (!state.updating) closeModal(); });
        el.querySelector('#dsfp-upd-cancel').addEventListener('click', () => { if (!state.updating) closeModal(); });
        el.querySelector('#dsfp-upd-confirm').addEventListener('click', () => runUpdate());

        state.modalEl = el;
        if (window.lucide) lucide.createIcons();
        return el;
    }

    function setModalStatus(type, html) {
        if (!state.modalEl) return;
        const box = state.modalEl.querySelector('#dsfp-upd-status');
        box.className = 'dsfp-upd-status' + (type ? ` ${type}` : '');
        box.innerHTML = html || '';
    }

    function openUpdateModal() {
        const info = state.info;
        if (!info || !info.latestVersion) return;
        const el = buildModal();
        el.querySelector('#dsfp-upd-versions').innerHTML = `
            <span>${escHtml(info.currentVersion || 'unknown')}</span>
            <span>&rarr;</span>
            <span class="dsfp-upd-ver-new">${escHtml(info.latestVersion)}</span>
        `;
        const relLink = el.querySelector('#dsfp-upd-release-link');
        if (info.releaseUrl) {
            relLink.href = info.releaseUrl;
            relLink.style.display = 'inline-flex';
        } else {
            relLink.style.display = 'none';
        }
        const confirmBtn = el.querySelector('#dsfp-upd-confirm');
        confirmBtn.disabled = false;
        confirmBtn.style.display = '';
        confirmBtn.innerHTML = `<i data-lucide="download"></i> Update to ${escHtml(info.latestVersion)}`;
        el.querySelector('#dsfp-upd-cancel').textContent = 'Cancel';
        setModalStatus('', '');
        el.style.display = 'flex';
        if (window.lucide) lucide.createIcons();
    }

    function closeModal() {
        if (state.modalEl) state.modalEl.style.display = 'none';
    }

    async function waitForServerRestart(maxAttempts = 30) {
        await new Promise(r => setTimeout(r, 2500));
        for (let i = 0; i < maxAttempts; i++) {
            try {
                const r = await fetch(`${VERSION_URL}?force=1`, { cache: 'no-store' });
                if (r.ok) return true;
            } catch { /* still restarting */ }
            await new Promise(r => setTimeout(r, 1500));
        }
        return false;
    }

    async function runUpdate() {
        if (state.updating || !state.info) return;
        state.updating = true;
        const el = state.modalEl;
        const confirmBtn = el.querySelector('#dsfp-upd-confirm');
        const cancelBtn = el.querySelector('#dsfp-upd-cancel');
        confirmBtn.disabled = true;
        cancelBtn.disabled = true;
        setModalStatus('info', `Fetching and applying <strong>${escHtml(state.info.latestVersion)}</strong>…`);

        try {
            const resp = await fetch(UPDATE_URL, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ targetTag: state.info.latestVersion })
            });
            const data = await resp.json().catch(() => ({}));
            if (!resp.ok || !data.success) {
                throw new Error(data.error || `Update failed (HTTP ${resp.status})`);
            }

            let msg = `Updated to <strong>${escHtml(data.newVersion)}</strong> (${escHtml(data.newCommit)}).`;
            if (data.stashed) {
                msg += `<br>Local edits to tracked files were safely backed up in <code>git stash</code>.`;
            }

            const hasRebuild = Array.isArray(data.rebuildServices) && data.rebuildServices.length > 0;
            if (hasRebuild) {
                const cmd = `docker compose up -d --build ${data.rebuildServices.join(' ')}`;
                msg += `<br><br>Some container images changed. Run this command to rebuild them without affecting your data:<div class="dsfp-upd-cmd">${escHtml(cmd)}</div>`;
            }

            if (data.restartingDashboard) {
                setModalStatus('success', `${msg}<br><br>Restarting dashboard…`);
                const backUp = await waitForServerRestart();
                if (backUp && !hasRebuild) {
                    window.location.reload();
                    return;
                }
                setModalStatus('success', `${msg}<br><br>${backUp ? 'Dashboard restarted. Click Reload to use the new version.' : 'Please refresh the page once the dashboard finishes restarting.'}`);
            } else {
                setModalStatus('success', msg);
            }

            confirmBtn.style.display = 'none';
            cancelBtn.disabled = false;
            cancelBtn.textContent = 'Reload page';
            cancelBtn.onclick = () => window.location.reload();
            state.info = { ...state.info, updateAvailable: false, currentVersion: data.newVersion };
            renderBanner();
        } catch (err) {
            setModalStatus('error', escHtml(err.message || 'Update failed'));
            confirmBtn.disabled = false;
            cancelBtn.disabled = false;
        } finally {
            state.updating = false;
        }
    }

    async function checkVersion(force = false) {
        try {
            const url = force ? `${VERSION_URL}?force=1` : VERSION_URL;
            const resp = await fetch(url, { headers: { 'Accept': 'application/json' }, cache: 'no-store' });
            const data = await resp.json();
            if (data && data.success) {
                state.info = data;
                renderBanner();
            }
        } catch {
            // Silently ignore offline / transient errors on version check
        }
    }

    function boot() {
        if (state.booted) return;
        state.booted = true;
        injectStyles();

        const observer = new MutationObserver(() => {
            const banner = document.getElementById('dsfp-update-banner');
            if (banner && state.info && state.info.updateAvailable && !banner.classList.contains('visible')) {
                renderBanner();
            }
        });
        observer.observe(document.documentElement, { childList: true, subtree: true });

        checkVersion(false);
    }

    window.DsfpUpdater = { checkVersion, openUpdateModal };

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', boot);
    } else {
        boot();
    }
})();
