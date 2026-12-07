(() => {
    const canvas = document.getElementById("statusChart");
    if (!canvas) return;

    const LABELS = ["ACTIVE", "PENDING", "DORMANT", "FROZEN", "CLOSED", "SUSPENDED"];
    const DOT = {
        ACTIVE:    { hex: "#16a34a", rgb: "22,163,74" },
        PENDING:   { hex: "#d97706", rgb: "217,119,6" },
        DORMANT:   { hex: "#7c3aed", rgb: "124,58,237" },
        FROZEN:    { hex: "#2563eb", rgb: "37,99,235" },
        CLOSED:    { hex: "#dc2626", rgb: "220,38,38" },
        SUSPENDED: { hex: "#9333ea", rgb: "147,51,234" },
    };

    const values    = (canvas.dataset.values || "").split(",").map(Number);
    const urlPrefix = canvas.dataset.statusUrlPrefix || "/accounts/status/";
    const ctx       = canvas.getContext("2d");
    const total     = values.reduce((a, b) => a + b, 0);
    const PAD       = { top: 50, right: 36, bottom: 72, left: 56 };

    let W = 0, H = 0, cw = 0, ch = 0;
    let aProg = 0, aFill = 0, aDots = 0, aText = 0;
    let hoverIdx = -1, animDone = false, rafId = null;

    /* ── helpers ───────────────────────────────────────────────── */
    const niceMax = v => {
        if (v <= 0) return 10;
        const p = Math.pow(10, Math.floor(Math.log10(v)));
        return Math.ceil(v / p) * p;
    };
    const easeOut3 = t => 1 - Math.pow(1 - t, 3);
    const easeBack = t => { const c = 2.5; return 1 + c * Math.pow(t-1,3) + (c-1) * Math.pow(t-1,2); };
    const xAt = i        => PAD.left + (i / (LABELS.length - 1)) * cw;
    const yAt = (v, mx)  => PAD.top  + ch - (v / mx) * ch;

    const roundRect = (x, y, w, h, r) => {
        ctx.beginPath();
        ctx.moveTo(x+r, y);       ctx.lineTo(x+w-r, y);
        ctx.arcTo(x+w, y,     x+w, y+r,   r);
        ctx.lineTo(x+w, y+h-r);
        ctx.arcTo(x+w, y+h,   x+w-r, y+h, r);
        ctx.lineTo(x+r, y+h);
        ctx.arcTo(x,   y+h,   x,   y+h-r, r);
        ctx.lineTo(x,  y+r);
        ctx.arcTo(x,   y,     x+r, y,     r);
        ctx.closePath();
    };

    /* ── main render ────────────────────────────────────────────── */
    const draw = () => {
        ctx.clearRect(0, 0, W, H);

        const mx   = niceMax(Math.max(...values, 1));
        const pts  = values.map((v, i) => ({ x: xAt(i), y: yAt(v, mx) }));
        const base = PAD.top + ch;

        /* subtle warm gradient behind the chart area */
        const bgG = ctx.createLinearGradient(0, PAD.top, 0, base);
        bgG.addColorStop(0, "rgba(238,242,255,0.6)");
        bgG.addColorStop(1, "rgba(248,250,255,0)");
        ctx.fillStyle = bgG;
        ctx.fillRect(PAD.left, PAD.top, cw, ch);

        /* ── grid lines + y-axis labels ─────────────────────────── */
        const GRIDS = 4;
        for (let g = 0; g <= GRIDS; g++) {
            const gy = PAD.top + (ch / GRIDS) * g;
            const gv = Math.round(mx * (1 - g / GRIDS));
            ctx.strokeStyle = g === GRIDS ? "#c8d1e8" : "#edf0f8";
            ctx.lineWidth   = g === GRIDS ? 1.5 : 1;
            ctx.beginPath(); ctx.moveTo(PAD.left, gy); ctx.lineTo(PAD.left + cw, gy); ctx.stroke();
            ctx.fillStyle    = "#b0bcd4";
            ctx.font         = "500 10px Segoe UI, Arial, sans-serif";
            ctx.textAlign    = "right";
            ctx.textBaseline = "middle";
            ctx.fillText(gv, PAD.left - 10, gy);
        }

        if (total === 0) {
            ctx.fillStyle    = "#b0bcd4";
            ctx.font         = "600 13px Segoe UI, Arial, sans-serif";
            ctx.textAlign    = "center"; ctx.textBaseline = "middle";
            ctx.fillText("No account data yet", PAD.left + cw / 2, PAD.top + ch / 2);
            return;
        }

        /* ── area fill (clipped to animation progress) ───────────── */
        ctx.save();
        ctx.beginPath();
        ctx.rect(PAD.left, 0, Math.min(cw, cw * aProg + 60), H);
        ctx.clip();

        const aG = ctx.createLinearGradient(0, PAD.top, 0, base);
        aG.addColorStop(0,   `rgba(99,102,241,${0.32 * aFill})`);
        aG.addColorStop(0.4, `rgba(79,70,229, ${0.15 * aFill})`);
        aG.addColorStop(1,   "rgba(49,89,217,0)");
        ctx.beginPath();
        ctx.moveTo(pts[0].x, base); ctx.lineTo(pts[0].x, pts[0].y);
        for (let i = 1; i < pts.length; i++) {
            const cx = (pts[i-1].x + pts[i].x) / 2;
            ctx.bezierCurveTo(cx, pts[i-1].y, cx, pts[i].y, pts[i].x, pts[i].y);
        }
        ctx.lineTo(pts[pts.length-1].x, base);
        ctx.closePath(); ctx.fillStyle = aG; ctx.fill();

        /* shine layer */
        const sG = ctx.createLinearGradient(0, PAD.top, 0, PAD.top + ch * 0.45);
        sG.addColorStop(0, `rgba(255,255,255,${0.24 * aFill})`);
        sG.addColorStop(1, "rgba(255,255,255,0)");
        ctx.beginPath();
        ctx.moveTo(pts[0].x, base); ctx.lineTo(pts[0].x, pts[0].y);
        for (let i = 1; i < pts.length; i++) {
            const cx = (pts[i-1].x + pts[i].x) / 2;
            ctx.bezierCurveTo(cx, pts[i-1].y, cx, pts[i].y, pts[i].x, pts[i].y);
        }
        ctx.lineTo(pts[pts.length-1].x, base);
        ctx.closePath(); ctx.fillStyle = sG; ctx.fill();
        ctx.restore();

        /* ── smooth gradient line ────────────────────────────────── */
        ctx.save();
        ctx.beginPath();
        ctx.rect(PAD.left, 0, cw * aProg, H);
        ctx.clip();

        ctx.shadowColor   = "rgba(99,102,241,0.45)";
        ctx.shadowBlur    = 14;
        ctx.shadowOffsetY = 2;

        const lG = ctx.createLinearGradient(PAD.left, 0, PAD.left + cw, 0);
        lG.addColorStop(0,    "#7c3aed");
        lG.addColorStop(0.33, "#4f46e5");
        lG.addColorStop(0.66, "#2563eb");
        lG.addColorStop(1,    "#1d4ed8");

        ctx.beginPath();
        ctx.moveTo(pts[0].x, pts[0].y);
        for (let i = 1; i < pts.length; i++) {
            const cx = (pts[i-1].x + pts[i].x) / 2;
            ctx.bezierCurveTo(cx, pts[i-1].y, cx, pts[i].y, pts[i].x, pts[i].y);
        }
        ctx.strokeStyle = lG;
        ctx.lineWidth   = 3;
        ctx.lineJoin    = "round"; ctx.lineCap = "round";
        ctx.stroke();
        ctx.shadowColor = "transparent"; ctx.shadowBlur = 0;
        ctx.restore();

        /* ── x-axis labels ───────────────────────────────────────── */
        LABELS.forEach((label, i) => {
            const c = DOT[label];
            ctx.globalAlpha = aText;
            ctx.beginPath();
            ctx.arc(xAt(i), base + 11, 2.5, 0, Math.PI * 2);
            ctx.fillStyle = `rgba(${c.rgb},0.6)`;
            ctx.fill();
            ctx.fillStyle    = "#7a8fa8";
            ctx.font         = "700 10px Segoe UI, Arial, sans-serif";
            ctx.textAlign    = "center"; ctx.textBaseline = "top";
            ctx.fillText(label, xAt(i), base + 17);
            ctx.globalAlpha = 1;
        });

        /* ── data-point markers ──────────────────────────────────── */
        pts.forEach((p, i) => {
            const s  = Math.min(1.5, Math.max(0, aDots));
            if (s <= 0) return;
            const isH = i === hoverIdx;
            const c   = DOT[LABELS[i]];

            /* layered glow rings */
            ctx.beginPath(); ctx.arc(p.x, p.y, (isH ? 14 : 11) * s, 0, Math.PI * 2);
            ctx.fillStyle = `rgba(${c.rgb},${isH ? 0.16 : 0.08})`; ctx.fill();

            ctx.beginPath(); ctx.arc(p.x, p.y, (isH ? 9 : 7) * s, 0, Math.PI * 2);
            ctx.fillStyle = `rgba(${c.rgb},${isH ? 0.28 : 0.16})`; ctx.fill();

            /* white halo with shadow */
            ctx.shadowColor = `rgba(${c.rgb},${isH ? 0.55 : 0.3})`;
            ctx.shadowBlur  = isH ? 12 : 6;
            ctx.beginPath(); ctx.arc(p.x, p.y, (isH ? 6 : 5) * s, 0, Math.PI * 2);
            ctx.fillStyle = "#fff"; ctx.fill();
            ctx.shadowColor = "transparent"; ctx.shadowBlur = 0;

            /* inner colored dot */
            ctx.beginPath(); ctx.arc(p.x, p.y, (isH ? 4 : 3.2) * s, 0, Math.PI * 2);
            ctx.fillStyle = c.hex; ctx.fill();

            /* value label — floats up on enter */
            if (values[i] > 0 && aText > 0.05) {
                const ly = p.y - (isH ? 14 : 11) * s - 8 - (1 - aText) * 10;
                ctx.globalAlpha  = aText;
                ctx.fillStyle    = "#1a3568";
                ctx.font         = "750 12px Segoe UI, Arial, sans-serif";
                ctx.textAlign    = "center"; ctx.textBaseline = "bottom";
                ctx.fillText(values[i], p.x, ly);
                ctx.globalAlpha = 1;
            }
        });

        /* ── hover tooltip ───────────────────────────────────────── */
        if (hoverIdx >= 0 && animDone) {
            const hx = pts[hoverIdx].x;
            const hy = pts[hoverIdx].y;
            const c  = DOT[LABELS[hoverIdx]];

            /* vertical + horizontal crosshairs */
            ctx.save();
            ctx.setLineDash([5, 5]);
            ctx.strokeStyle = `rgba(${c.rgb},0.28)`; ctx.lineWidth = 1.5;
            ctx.beginPath(); ctx.moveTo(hx, PAD.top + 4); ctx.lineTo(hx, base); ctx.stroke();
            ctx.strokeStyle = `rgba(${c.rgb},0.18)`; ctx.lineWidth = 1;
            ctx.beginPath(); ctx.moveTo(PAD.left, hy); ctx.lineTo(PAD.left + cw, hy); ctx.stroke();
            ctx.restore();

            /* y-axis value callout */
            ctx.fillStyle    = "#0f1f45";
            ctx.font         = "600 10px Segoe UI, Arial, sans-serif";
            ctx.textAlign    = "right"; ctx.textBaseline = "middle";
            ctx.fillText(values[hoverIdx], PAD.left - 10, hy);

            /* tooltip card */
            const pct = total > 0 ? (values[hoverIdx] * 100 / total).toFixed(1) : "0.0";
            const cv  = String(values[hoverIdx]);
            const tpw = 178, tph = 64;
            let   tx  = hx - tpw / 2;
            tx = Math.max(PAD.left + 2, Math.min(tx, PAD.left + cw - tpw - 2));
            const ty  = Math.max(PAD.top + 6, hy - tph - 22);

            /* drop shadow */
            ctx.shadowColor   = "rgba(10,20,70,0.28)";
            ctx.shadowBlur    = 20;
            ctx.shadowOffsetY = 7;
            roundRect(tx, ty, tpw, tph, 11);
            ctx.fillStyle = "#0d1b3e"; ctx.fill();
            ctx.shadowColor = "transparent"; ctx.shadowBlur = 0; ctx.shadowOffsetY = 0;

            /* border glow */
            ctx.strokeStyle = `rgba(${c.rgb},0.55)`; ctx.lineWidth = 1;
            roundRect(tx, ty, tpw, tph, 11); ctx.stroke();

            /* left accent (clipped to card shape) */
            ctx.save();
            roundRect(tx, ty, tpw, tph, 11); ctx.clip();
            ctx.fillStyle = c.hex;
            ctx.fillRect(tx, ty, 5, tph);
            ctx.restore();

            /* status name */
            ctx.textAlign = "left"; ctx.textBaseline = "alphabetic";
            ctx.font      = "750 13px Segoe UI, Arial, sans-serif";
            ctx.fillStyle = "#ffffff";
            ctx.fillText(LABELS[hoverIdx], tx + 17, ty + 25);

            /* count badge */
            ctx.font = "700 11px Segoe UI, Arial, sans-serif";
            const bw = ctx.measureText(cv).width + 18;
            roundRect(tx + 17, ty + 33, bw, 20, 5);
            ctx.fillStyle = `rgba(${c.rgb},0.28)`; ctx.fill();
            ctx.fillStyle    = c.hex;
            ctx.textAlign    = "center"; ctx.textBaseline = "middle";
            ctx.fillText(cv, tx + 17 + bw / 2, ty + 33 + 10);

            /* percentage */
            ctx.fillStyle    = "#6e8bb5";
            ctx.font         = "400 11px Segoe UI, Arial, sans-serif";
            ctx.textAlign    = "left"; ctx.textBaseline = "middle";
            ctx.fillText(`${pct}% of total`, tx + 17 + bw + 9, ty + 33 + 10);
        }
    };

    /* ── animation loop ─────────────────────────────────────────── */
    let t0 = null;
    const DUR = 1100;

    const tick = t => {
        if (!t0) t0 = t;
        const e = t - t0;
        aProg = Math.min(1,   easeOut3(e / (DUR * 0.65)));
        aFill = Math.min(1,   easeOut3(Math.max(0, e - 100) / (DUR * 0.65)));
        aDots = Math.min(1.5, Math.max(0, easeBack(Math.max(0, e - 580) / 320)));
        aText = Math.min(1,   easeOut3(Math.max(0, e - 650) / 380));
        draw();
        if (e < DUR + 60) {
            rafId = requestAnimationFrame(tick);
        } else {
            aDots = 1; aText = 1; animDone = true; draw();
        }
    };

    /* ── resize + HiDPI ─────────────────────────────────────────── */
    const resize = () => {
        const dpr  = window.devicePixelRatio || 1;
        const rect = canvas.getBoundingClientRect();
        W = rect.width; H = rect.height;
        canvas.width  = W * dpr;
        canvas.height = H * dpr;
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        cw = W - PAD.left - PAD.right;
        ch = H - PAD.top  - PAD.bottom;
        draw();
    };

    /* ── interaction ────────────────────────────────────────────── */
    const hitIndex = e => {
        if (!animDone) return -1;
        const rect = canvas.getBoundingClientRect();
        const mx   = e.clientX - rect.left;
        const step = cw / (LABELS.length - 1);
        for (let i = 0; i < LABELS.length; i++) {
            if (Math.abs(mx - xAt(i)) < step / 2) return i;
        }
        return -1;
    };

    let lh = -1;
    canvas.addEventListener("pointermove", e => {
        const idx = hitIndex(e);
        canvas.style.cursor = idx >= 0 ? "pointer" : "default";
        if (idx !== lh) { lh = idx; hoverIdx = idx; draw(); }
    });
    canvas.addEventListener("pointerleave", () => {
        lh = -1; hoverIdx = -1;
        canvas.style.cursor = "default"; draw();
    });
    canvas.addEventListener("click", e => {
        const idx = hitIndex(e);
        if (idx >= 0) window.location.assign(urlPrefix + encodeURIComponent(LABELS[idx]));
    });

    resize();
    window.addEventListener("resize", () => {
        resize();
        if (rafId) cancelAnimationFrame(rafId);
        t0 = null; animDone = false;
        rafId = requestAnimationFrame(tick);
    });
    rafId = requestAnimationFrame(tick);
})();
