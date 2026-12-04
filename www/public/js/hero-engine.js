/* SoliKV Landing Hero — 3D Isometric Sharded Memory Lattice & Bus Engine
   An original architectural canvas backdrop crafted specifically for SoliKV:
     • True back-to-front 3D isometric silicon wafer of extruded memory cells
       organized into 16 multi-core shard zones with spring-damped elevation
     • Orthogonal data-bus light trains racing along isometric grid grooves,
       striking destination cells and triggering diamond floor ripples
     • Magnetic cursor hover field lifting nearby monoliths with specular rims
     • Click-anywhere 3D isometric diamond shockwave propagating tile-by-tile
     • 4 distinct live engine topographies synced to the showcase tabs:
         - resp:    Hot-key batched convergence spires (teal & amber)
         - rest:    Synchronized HTTP/JSON kinetic scanline waves (sky)
         - lua:     Atomic Lua 5.1 locked transaction frame & raster sweep (amber)
         - cluster: 3 elevated shard islands linked by 3D parabolic PSYNC arcs (violet)
     • Specular spotlight & subtle 3D tilt on .code-window and .cli-box
     • Full prefers-reduced-motion, IntersectionObserver, visibilitychange,
       ResizeObserver & soli:load instant-navigation lifecycle */
(function () {
  "use strict";

  var mounted = null;
  var unmount = null;

  function sync() {
    var container = document.querySelector("[data-kv-hero-bg]");
    if (container === mounted) return;
    if (unmount) unmount();
    unmount = container ? mount(container) : null;
    mounted = unmount ? container : null;
  }

  function mount(container) {
    var canvas = container.querySelector("[data-kv-hero-canvas]");
    if (!canvas || !canvas.getContext) return null;
    var ctx = canvas.getContext("2d");
    if (!ctx) return null;

    var hero = container.closest(".hero") || container.parentElement;
    var reduceMotion = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;

    // -------------------------------------------------------------------------
    // Deterministic PRNG
    // -------------------------------------------------------------------------
    function mulberry32(seed) {
      return function () {
        seed |= 0;
        seed = (seed + 0x6d2b79f5) | 0;
        var t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
      };
    }
    var rand = mulberry32(0x4b563136);

    // -------------------------------------------------------------------------
    // Palette & Color Helpers
    // -------------------------------------------------------------------------
    function rgba(rgb, a) {
      if (a <= 0.001) return "rgba(0,0,0,0)";
      var c = a > 1 ? 1 : a;
      return "rgba(" + Math.round(rgb[0]) + "," + Math.round(rgb[1]) + "," + Math.round(rgb[2]) + "," + c.toFixed(3) + ")";
    }

    function lerpRgb(a, b, t) {
      return [
        a[0] + (b[0] - a[0]) * t,
        a[1] + (b[1] - a[1]) * t,
        a[2] + (b[2] - a[2]) * t
      ];
    }

    var PAL = {
      bg: [7, 8, 11],
      slabDark: [13, 15, 20],
      slabLeft: [16, 20, 26],
      slabRight: [22, 27, 35],
      slabTop: [19, 23, 30],
      gridLine: [76, 88, 102],
      teal: [20, 184, 166],
      tealBright: [45, 212, 191],
      mint: [153, 246, 228],
      sky: [56, 189, 248],
      amber: [245, 158, 11],
      amberBright: [251, 191, 36],
      violet: [167, 139, 250],
      emerald: [52, 211, 153],
      white: [248, 250, 252]
    };

    var MODE_COLORS = {
      resp: PAL.tealBright,
      rest: PAL.sky,
      lua: PAL.amberBright,
      cluster: PAL.violet
    };

    // -------------------------------------------------------------------------
    // Isometric Grid Topology (16 x 16 = 256 silicon memory cells = 16 shards)
    // -------------------------------------------------------------------------
    var GRID = 16;
    var HALF = (GRID - 1) * 0.5;
    var cells = new Array(GRID * GRID);

    function cellIndex(x, z) {
      return z * GRID + x;
    }

    // Assign each cell a shard (4x4 super-blocks -> 16 shards) and cluster island (0, 1, 2)
    for (var gz = 0; gz < GRID; gz++) {
      for (var gx = 0; gx < GRID; gx++) {
        var sx = Math.floor(gx / 4);
        var sz = Math.floor(gz / 4);
        var shard = sz * 4 + sx;

        // 3 cluster islands separated by subtle slot trenches
        var island = -1;
        if (gx >= 1 && gx <= 5 && gz >= 2 && gz <= 7) island = 0;
        else if (gx >= 9 && gx <= 14 && gz >= 1 && gz <= 6) island = 1;
        else if (gx >= 5 && gx <= 11 && gz >= 9 && gz <= 14) island = 2;

        // Distance from center (0..1)
        var dx = (gx - HALF) / HALF;
        var dz = (gz - HALF) / HALF;
        var dist = Math.sqrt(dx * dx + dz * dz);

        cells[cellIndex(gx, gz)] = {
          gx: gx,
          gz: gz,
          shard: shard,
          island: island,
          dist: dist,
          phase: rand() * Math.PI * 2,
          baseBias: rand() * 0.35,
          h: 0,
          v: 0,
          heat: 0,
          hitColor: PAL.tealBright.slice()
        };
      }
    }

    // Hot-key spire coordinates on left/right shoulders so they frame the hero cleanly
    var HOT_SPIRES = [
      { gx: 3, gz: 6, weight: 1.0 },
      { gx: 4, gz: 6, weight: 0.72 },
      { gx: 3, gz: 7, weight: 0.68 },
      { gx: 12, gz: 5, weight: 0.95 },
      { gx: 11, gz: 5, weight: 0.70 },
      { gx: 12, gz: 6, weight: 0.65 },
      { gx: 6, gz: 12, weight: 0.78 },
      { gx: 10, gz: 11, weight: 0.82 }
    ];

    // 3 cluster island centers for 3D parabolic replication / resharding arcs
    var ISLAND_CENTERS = [
      { gx: 3, gz: 4.5 },
      { gx: 11.5, gz: 3.5 },
      { gx: 8, gz: 11.5 }
    ];

    // -------------------------------------------------------------------------
    // Canvas Sizing & Isometric Camera Geometry
    // -------------------------------------------------------------------------
    var width = 1280;
    var height = 860;
    var dpr = 1;
    var tileW = 46;
    var tileH = 22;
    var originX = 640;
    var originY = 430;

    function resize() {
      var rect = container.getBoundingClientRect();
      width = Math.max(320, rect.width || window.innerWidth);
      height = Math.max(520, rect.height || 820);
      dpr = Math.min(window.devicePixelRatio || 1, 2);
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
      canvas.style.width = width + "px";
      canvas.style.height = height + "px";
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

      // Scale diamond footprint to fill the hero generously across all viewports
      var span = Math.max(width * 0.96, height * 1.18);
      tileW = Math.max(28, Math.min(66, span / 17.0));
      tileH = tileW * 0.48;
      // Offset slightly toward the open right/center stage on wide screens
      originX = width >= 1024 ? width * 0.55 : width * 0.5;
      originY = Math.min(height * 0.50, 470);
    }

    // -------------------------------------------------------------------------
    // Interactive State
    // -------------------------------------------------------------------------
    var pointer = { tx: 0, ty: 0, x: 0, y: 0, sx: -9999, sy: -9999, gx: -99, gz: -99, active: false };
    var scrollShift = { target: 0, current: 0 };

    var activeMode = "resp";
    var previewMode = null;
    var modeColorCurrent = PAL.tealBright.slice();
    var modeMix = { resp: 1, rest: 0, lua: 0, cluster: 0 };

    // Isometric diamond shockwaves (propagating across grid coordinates)
    var ripples = [];
    // Orthogonal data-bus light trains
    var trains = [];
    // 3D parabolic replication / resharding arcs (Cluster mode + occasional ambient)
    var arcs = [];

    function spawnRipple(gx, gz, col, strength, speed) {
      if (reduceMotion) return;
      ripples.push({
        gx: gx,
        gz: gz,
        r: 0.2,
        maxR: (strength || 1) * 14,
        speed: speed || 13,
        color: col || modeColorCurrent,
        alpha: 0.95
      });
      if (ripples.length > 7) ripples.shift();
    }

    function spawnTrain(forceMode) {
      var axis = rand() < 0.5 ? "x" : "z";
      var dir = rand() < 0.5 ? 1 : -1;
      var lane = Math.floor(rand() * GRID);
      var target = Math.floor(2 + rand() * (GRID - 4));
      var mode = forceMode || previewMode || activeMode;

      // In RESP mode, bias half of trains toward the glowing hot-key spires
      if (mode === "resp" && rand() < 0.55) {
        var sp = HOT_SPIRES[Math.floor(rand() * HOT_SPIRES.length)];
        lane = axis === "x" ? sp.gz : sp.gx;
        target = axis === "x" ? sp.gx : sp.gz;
      }

      var start = dir > 0 ? -0.8 : GRID - 0.2;
      trains.push({
        axis: axis,
        dir: dir,
        lane: lane,
        pos: start,
        target: target,
        speed: 8.5 + rand() * 7.5,
        tail: 2.2 + rand() * 2.0,
        color: (mode === "resp" && rand() < 0.32) ? PAL.amberBright : (MODE_COLORS[mode] || PAL.tealBright),
        hit: false,
        life: 1.0
      });
    }

    function spawnClusterArc(fromIdx, toIdx, col) {
      var a = ISLAND_CENTERS[fromIdx];
      var b = ISLAND_CENTERS[toIdx];
      arcs.push({
        ax: a.gx + (rand() - 0.5) * 2.4,
        az: a.gz + (rand() - 0.5) * 2.4,
        bx: b.gx + (rand() - 0.5) * 2.4,
        bz: b.gz + (rand() - 0.5) * 2.4,
        t: 0,
        speed: 0.58 + rand() * 0.35,
        peak: 78 + rand() * 52,
        color: col || PAL.violet,
        landed: false
      });
    }

    // Seed initial trains
    for (var ti = 0; ti < 14; ti++) {
      spawnTrain("resp");
      trains[ti].pos = rand() * (GRID - 1);
    }

    // Seed initial cluster arcs
    for (var ai = 0; ai < 5; ai++) {
      var f = ai % 3;
      var to = (f + 1 + (ai % 2)) % 3;
      spawnClusterArc(f, to, ai % 2 === 0 ? PAL.violet : PAL.tealBright);
      arcs[ai].t = rand();
    }

    // -------------------------------------------------------------------------
    // Projection Helpers (Grid Space <-> Screen Space)
    // -------------------------------------------------------------------------
    function projectIso(gx, gz, elev, camX, camY, yawSkew) {
      var rx = gx - HALF;
      var rz = gz - HALF;

      // Subtle interactive yaw rotation around vertical axis
      var cosA = Math.cos(yawSkew);
      var sinA = Math.sin(yawSkew);
      var x1 = rx * cosA - rz * sinA;
      var z1 = rx * sinA + rz * cosA;

      // Subtle perspective foreshortening along depth (x1 + z1)
      var depthSum = x1 + z1;
      var persp = 1 + depthSum * 0.016;

      var sx = originX + (x1 - z1) * tileW * 0.5 * persp + camX * (0.7 + persp * 0.3);
      var sy = originY + depthSum * tileH * 0.5 * persp - elev * persp + camY * (0.7 + persp * 0.3);
      return { x: sx, y: sy, p: persp };
    }

    // Approximate inverse projection (screen -> grid) for cursor magnetism & click ripples
    function screenToGrid(sx, sy, camX, camY) {
      var dx = (sx - originX - camX) / (tileW * 0.5);
      var dy = (sy - originY - camY) / (tileH * 0.5);
      var rx = (dx + dy) * 0.5;
      var rz = (dy - dx) * 0.5;
      return { gx: rx + HALF, gz: rz + HALF };
    }

    // -------------------------------------------------------------------------
    // Mode Switching & Public API
    // -------------------------------------------------------------------------
    function setMode(mode, silent) {
      if (!MODE_COLORS[mode]) return;
      var changed = activeMode !== mode;
      activeMode = mode;
      container.setAttribute("data-mode", mode);
      if (changed && !silent) {
        spawnRipple(HALF, HALF, MODE_COLORS[mode], 1.15, 16);
        for (var k = 0; k < 5; k++) spawnTrain(mode);
        if (mode === "cluster") {
          spawnClusterArc(0, 1, PAL.violet);
          spawnClusterArc(1, 2, PAL.tealBright);
          spawnClusterArc(2, 0, PAL.violet);
        }
      }
      if (reduceMotion) {
        modeColorCurrent = MODE_COLORS[mode].slice();
        for (var mk in modeMix) modeMix[mk] = (mk === mode) ? 1 : 0;
        renderFrame(0);
      }
    }

    var api = window.__kvHero = {
      setMode: function (mode) { setMode(mode, false); },
      previewMode: function (mode) {
        previewMode = (mode && MODE_COLORS[mode]) ? mode : null;
      },
      pulse: function (tone) {
        var col = (tone && PAL[tone]) ? PAL[tone] : PAL.emerald;
        spawnRipple(HALF, HALF, col, 1.35, 18);
        for (var i = 0; i < 6; i++) spawnTrain(activeMode);
      }
    };

    // -------------------------------------------------------------------------
    // Specular Spotlight + Subtle 3D Tilt on .code-window and .cli-box
    // -------------------------------------------------------------------------
    function attachSpotlight(el, withTilt) {
      if (!el || reduceMotion) return;
      el.addEventListener("pointermove", function (e) {
        var r = el.getBoundingClientRect();
        if (!r.width || !r.height) return;
        var lx = e.clientX - r.left;
        var ly = e.clientY - r.top;
        el.style.setProperty("--spot-x", lx.toFixed(1) + "px");
        el.style.setProperty("--spot-y", ly.toFixed(1) + "px");
        el.style.setProperty("--spot-a", "1");
        if (withTilt) {
          var overCode = e.target && e.target.closest && e.target.closest("pre");
          if (overCode) {
            el.style.setProperty("--tilt-x", "0deg");
            el.style.setProperty("--tilt-y", "0deg");
          } else {
            var rx = ((ly / r.height) - 0.5) * -2.0;
            var ry = ((lx / r.width) - 0.5) * 2.0;
            el.style.setProperty("--tilt-x", rx.toFixed(2) + "deg");
            el.style.setProperty("--tilt-y", ry.toFixed(2) + "deg");
          }
        }
      }, { passive: true });
      el.addEventListener("pointerleave", function () {
        el.style.setProperty("--spot-a", "0");
        if (withTilt) {
          el.style.setProperty("--tilt-x", "0deg");
          el.style.setProperty("--tilt-y", "0deg");
        }
      }, { passive: true });
    }

    if (hero) {
      attachSpotlight(hero.querySelector(".code-window"), true);
      attachSpotlight(hero.querySelector(".cli-box"), false);

      hero.addEventListener("pointermove", function (e) {
        var rect = container.getBoundingClientRect();
        if (!rect.width || !rect.height) return;
        var nx = (e.clientX - rect.left) / rect.width;
        var ny = (e.clientY - rect.top) / rect.height;
        pointer.tx = (nx - 0.5) * 2;
        pointer.ty = (ny - 0.5) * 2;
        pointer.sx = e.clientX - rect.left;
        pointer.sy = e.clientY - rect.top;
        pointer.active = true;
      }, { passive: true });

      hero.addEventListener("pointerleave", function () {
        pointer.tx = 0;
        pointer.ty = 0;
        pointer.active = false;
      }, { passive: true });

      hero.addEventListener("pointerdown", function (e) {
        if (reduceMotion) return;
        if (e.target && e.target.closest && e.target.closest("a, button, .code-window, .cli-box")) return;
        var rect = container.getBoundingClientRect();
        var sx = e.clientX - rect.left;
        var sy = e.clientY - rect.top;
        var camX = -pointer.x * 20;
        var camY = -pointer.y * 14 - scrollShift.current * 42;
        var g = screenToGrid(sx, sy, camX, camY);
        var col = MODE_COLORS[previewMode || activeMode] || PAL.tealBright;
        spawnRipple(g.gx, g.gz, col, 0.9, 15);
      }, { passive: true });
    }

    function updateScroll() {
      if (!hero) return;
      var rect = hero.getBoundingClientRect();
      scrollShift.target = Math.max(-0.4, Math.min(1.4, -rect.top / Math.max(height, 1)));
    }
    window.addEventListener("scroll", updateScroll, { passive: true });

    resize();

    // -------------------------------------------------------------------------
    // Drawing Helpers for 3D Isometric Extruded Memory Cells
    // -------------------------------------------------------------------------
    function drawCellPrism(gx, gz, h, heat, glowCol, fade, camX, camY, yawSkew) {
      var pad = 0.43;
      // 4 corners of the tile footprint
      var cN = projectIso(gx - pad, gz - pad, 0, camX, camY, yawSkew); // Top/North
      var cE = projectIso(gx + pad, gz - pad, 0, camX, camY, yawSkew); // Right/East
      var cS = projectIso(gx + pad, gz + pad, 0, camX, camY, yawSkew); // Bottom/South
      var cW = projectIso(gx - pad, gz + pad, 0, camX, camY, yawSkew); // Left/West

      // Cull offscreen cells cheaply
      if (cS.x < -80 || cN.x > width + 80 || cS.y < -80 || cN.y > height + 120) return;

      var clampedHeat = Math.max(0, Math.min(1, heat));

      // Subtle floor etched cell border
      if (h < 1.2) {
        ctx.beginPath();
        ctx.moveTo(cN.x, cN.y);
        ctx.lineTo(cE.x, cE.y);
        ctx.lineTo(cS.x, cS.y);
        ctx.lineTo(cW.x, cW.y);
        ctx.closePath();

        if (clampedHeat > 0.04) {
          ctx.fillStyle = rgba(glowCol, clampedHeat * 0.14 * fade);
          ctx.fill();
        } else {
          ctx.fillStyle = rgba(PAL.slabDark, 0.32 * fade);
          ctx.fill();
        }
        ctx.strokeStyle = rgba(
          clampedHeat > 0.1 ? glowCol : PAL.gridLine,
          (0.11 + clampedHeat * 0.34) * fade
        );
        ctx.lineWidth = 0.85;
        ctx.stroke();
        return;
      }

      // Elevated 3D prism top corners
      var tN = projectIso(gx - pad, gz - pad, h, camX, camY, yawSkew);
      var tE = projectIso(gx + pad, gz - pad, h, camX, camY, yawSkew);
      var tS = projectIso(gx + pad, gz + pad, h, camX, camY, yawSkew);
      var tW = projectIso(gx - pad, gz + pad, h, camX, camY, yawSkew);

      // Soft ambient drop shadow on floor beneath elevated cell
      ctx.beginPath();
      ctx.moveTo(cN.x, cN.y);
      ctx.lineTo(cE.x, cE.y);
      ctx.lineTo(cS.x, cS.y);
      ctx.lineTo(cW.x, cW.y);
      ctx.closePath();
      ctx.fillStyle = rgba(PAL.bg, Math.min(0.68, 0.25 + h * 0.012) * fade);
      ctx.fill();

      // Left vertical face (West -> South)
      var gLeft = ctx.createLinearGradient(tW.x, tW.y, cS.x, cS.y);
      gLeft.addColorStop(0, rgba(lerpRgb(PAL.slabLeft, glowCol, clampedHeat * 0.34), 0.92 * fade));
      gLeft.addColorStop(1, rgba(PAL.bg, 0.95 * fade));
      ctx.beginPath();
      ctx.moveTo(tW.x, tW.y);
      ctx.lineTo(tS.x, tS.y);
      ctx.lineTo(cS.x, cS.y);
      ctx.lineTo(cW.x, cW.y);
      ctx.closePath();
      ctx.fillStyle = gLeft;
      ctx.fill();

      // Right vertical face (South -> East) — subtly brighter directional light
      var gRight = ctx.createLinearGradient(tE.x, tE.y, cS.x, cS.y);
      gRight.addColorStop(0, rgba(lerpRgb(PAL.slabRight, glowCol, clampedHeat * 0.48), 0.94 * fade));
      gRight.addColorStop(1, rgba(PAL.slabDark, 0.94 * fade));
      ctx.beginPath();
      ctx.moveTo(tS.x, tS.y);
      ctx.lineTo(tE.x, tE.y);
      ctx.lineTo(cE.x, cE.y);
      ctx.lineTo(cS.x, cS.y);
      ctx.closePath();
      ctx.fillStyle = gRight;
      ctx.fill();

      // Top diamond face
      var topFill = lerpRgb(PAL.slabTop, glowCol, 0.08 + clampedHeat * 0.38);
      ctx.beginPath();
      ctx.moveTo(tN.x, tN.y);
      ctx.lineTo(tE.x, tE.y);
      ctx.lineTo(tS.x, tS.y);
      ctx.lineTo(tW.x, tW.y);
      ctx.closePath();
      ctx.fillStyle = rgba(topFill, 0.94 * fade);
      ctx.fill();

      // Crisp specular top-face bevel stroke
      ctx.strokeStyle = rgba(
        lerpRgb(PAL.gridLine, glowCol, 0.3 + clampedHeat * 0.7),
        (0.24 + clampedHeat * 0.68) * fade
      );
      ctx.lineWidth = 0.95 + clampedHeat * 0.45;
      ctx.stroke();

      // Bright leading-edge specular highlight on front-facing ridge (W -> S -> E)
      if (clampedHeat > 0.25) {
        ctx.beginPath();
        ctx.moveTo(tW.x, tW.y);
        ctx.lineTo(tS.x, tS.y);
        ctx.lineTo(tE.x, tE.y);
        ctx.strokeStyle = rgba(PAL.white, (clampedHeat - 0.25) * 0.55 * fade);
        ctx.lineWidth = 1.05;
        ctx.stroke();
      }

      // Subtle vertical edge highlight down the front spine
      ctx.beginPath();
      ctx.moveTo(tS.x, tS.y);
      ctx.lineTo(cS.x, cS.y);
      ctx.strokeStyle = rgba(glowCol, (0.14 + clampedHeat * 0.42) * fade);
      ctx.lineWidth = 0.85;
      ctx.stroke();

      // Soft bloom halo above very hot monoliths
      if (clampedHeat > 0.55 && h > 10) {
        var haloR = tileW * (0.42 + clampedHeat * 0.35);
        var gHalo = ctx.createRadialGradient(tN.x, (tN.y + tS.y) * 0.5, 1, tN.x, (tN.y + tS.y) * 0.5, haloR);
        gHalo.addColorStop(0, rgba(glowCol, (clampedHeat - 0.5) * 0.42 * fade));
        gHalo.addColorStop(1, rgba(glowCol, 0));
        ctx.fillStyle = gHalo;
        ctx.beginPath();
        ctx.arc(tN.x, (tN.y + tS.y) * 0.5, haloR, 0, Math.PI * 2);
        ctx.fill();
      }
    }

    // -------------------------------------------------------------------------
    // Layer 1: Atmospheric Light Field & Wafer Horizon
    // -------------------------------------------------------------------------
    function drawAtmosphere(t, camX, camY) {
      var cx = originX + camX * 0.35;
      var cy = originY - 60 + camY * 0.35;
      var rad = Math.max(width, height) * 0.62;

      var g1 = ctx.createRadialGradient(cx, cy, rad * 0.04, cx, cy, rad);
      g1.addColorStop(0, rgba(modeColorCurrent, 0.125));
      g1.addColorStop(0.42, rgba(PAL.teal, 0.05));
      g1.addColorStop(1, rgba(PAL.teal, 0));
      ctx.fillStyle = g1;
      ctx.fillRect(0, 0, width, height);

      // Warm amber counter-glow on opposite shoulder
      var ax = originX + width * 0.28 + Math.cos(t * 0.22) * 40;
      var ay = originY - height * 0.12 + Math.sin(t * 0.18) * 28;
      var g2 = ctx.createRadialGradient(ax, ay, 0, ax, ay, rad * 0.62);
      g2.addColorStop(0, rgba(PAL.amber, 0.068));
      g2.addColorStop(1, rgba(PAL.amber, 0));
      ctx.fillStyle = g2;
      ctx.fillRect(0, 0, width, height);

      // Cursor caustic spotlight over the lattice
      if (pointer.active && !reduceMotion) {
        var gCur = ctx.createRadialGradient(pointer.sx, pointer.sy, 0, pointer.sx, pointer.sy, 220);
        gCur.addColorStop(0, rgba(modeColorCurrent, 0.11));
        gCur.addColorStop(0.5, rgba(modeColorCurrent, 0.03));
        gCur.addColorStop(1, rgba(modeColorCurrent, 0));
        ctx.fillStyle = gCur;
        ctx.beginPath();
        ctx.arc(pointer.sx, pointer.sy, 220, 0, Math.PI * 2);
        ctx.fill();
      }
    }

    // -------------------------------------------------------------------------
    // Layer 2: Extended Architectural Floor Bus Grooves
    // -------------------------------------------------------------------------
    function drawBusGrooves(camX, camY, yawSkew) {
      ctx.lineWidth = 0.8;
      for (var i = 0; i <= GRID; i++) {
        var isMajor = i % 4 === 0;
        var alpha = isMajor ? 0.20 : 0.07;
        var col = isMajor ? modeColorCurrent : PAL.gridLine;

        // X-axis groove
        var xa = projectIso(-0.5, i - 0.5, 0, camX, camY, yawSkew);
        var xb = projectIso(GRID - 0.5, i - 0.5, 0, camX, camY, yawSkew);
        var gxGrad = ctx.createLinearGradient(xa.x, xa.y, xb.x, xb.y);
        gxGrad.addColorStop(0, rgba(col, 0));
        gxGrad.addColorStop(0.18, rgba(col, alpha));
        gxGrad.addColorStop(0.82, rgba(col, alpha));
        gxGrad.addColorStop(1, rgba(col, 0));
        ctx.strokeStyle = gxGrad;
        ctx.beginPath();
        ctx.moveTo(xa.x, xa.y);
        ctx.lineTo(xb.x, xb.y);
        ctx.stroke();

        // Z-axis groove
        var za = projectIso(i - 0.5, -0.5, 0, camX, camY, yawSkew);
        var zb = projectIso(i - 0.5, GRID - 0.5, 0, camX, camY, yawSkew);
        var gzGrad = ctx.createLinearGradient(za.x, za.y, zb.x, zb.y);
        gzGrad.addColorStop(0, rgba(col, 0));
        gzGrad.addColorStop(0.18, rgba(col, alpha));
        gzGrad.addColorStop(0.82, rgba(col, alpha));
        gzGrad.addColorStop(1, rgba(col, 0));
        ctx.strokeStyle = gzGrad;
        ctx.beginPath();
        ctx.moveTo(za.x, za.y);
        ctx.lineTo(zb.x, zb.y);
        ctx.stroke();
      }
    }

    // -------------------------------------------------------------------------
    // Layer 3: Orthogonal Data-Bus Light Trains (Between Grid Tiles)
    // -------------------------------------------------------------------------
    var trainSpawnTimer = 0;

    function updateAndDrawTrains(dt, camX, camY, yawSkew) {
      if (!reduceMotion) {
        trainSpawnTimer += dt;
        if (trainSpawnTimer > 0.19 && trains.length < 18) {
          trainSpawnTimer = 0;
          spawnTrain();
        }
      }

      for (var i = trains.length - 1; i >= 0; i--) {
        var tr = trains[i];
        if (!reduceMotion) {
          tr.pos += tr.speed * tr.dir * dt;

          // Strike target cell when passing through it
          if (!tr.hit && ((tr.dir > 0 && tr.pos >= tr.target) || (tr.dir < 0 && tr.pos <= tr.target))) {
            tr.hit = true;
            var hx = tr.axis === "x" ? tr.target : tr.lane;
            var hz = tr.axis === "x" ? tr.lane : tr.target;
            if (hx >= 0 && hx < GRID && hz >= 0 && hz < GRID) {
              var cell = cells[cellIndex(hx, hz)];
              cell.v += 130;
              cell.heat = Math.min(1, cell.heat + 0.95);
              cell.hitColor = tr.color.slice();
              // Occasional subtle floor ripple on arrival
              if (rand() < 0.35) {
                spawnRipple(hx, hz, tr.color, 0.38, 10);
              }
            }
          }

          if (tr.pos < -3 || tr.pos > GRID + 3) {
            trains.splice(i, 1);
            continue;
          }
        }

        // Compute head and tail on the grid groove offset by -0.5
        var hgx = tr.axis === "x" ? tr.pos : tr.lane - 0.5;
        var hgz = tr.axis === "x" ? tr.lane - 0.5 : tr.pos;
        var tgx = tr.axis === "x" ? tr.pos - tr.tail * tr.dir : tr.lane - 0.5;
        var tgz = tr.axis === "x" ? tr.lane - 0.5 : tr.pos - tr.tail * tr.dir;

        var pHead = projectIso(hgx, hgz, 1.5, camX, camY, yawSkew);
        var pTail = projectIso(tgx, tgz, 1.5, camX, camY, yawSkew);

        var grad = ctx.createLinearGradient(pTail.x, pTail.y, pHead.x, pHead.y);
        grad.addColorStop(0, rgba(tr.color, 0));
        grad.addColorStop(1, rgba(tr.color, 0.88));
        ctx.strokeStyle = grad;
        ctx.lineWidth = 2.0;
        ctx.beginPath();
        ctx.moveTo(pTail.x, pTail.y);
        ctx.lineTo(pHead.x, pHead.y);
        ctx.stroke();

        var gHead = ctx.createRadialGradient(pHead.x, pHead.y, 0.5, pHead.x, pHead.y, 7.5);
        gHead.addColorStop(0, rgba(PAL.white, 0.92));
        gHead.addColorStop(0.4, rgba(tr.color, 0.82));
        gHead.addColorStop(1, rgba(tr.color, 0));
        ctx.fillStyle = gHead;
        ctx.beginPath();
        ctx.arc(pHead.x, pHead.y, 7.5, 0, Math.PI * 2);
        ctx.fill();
      }
    }

    // -------------------------------------------------------------------------
    // Layer 4: Mode Overlays (Lua Atomic Lock Frame & Cluster 3D Parabolic Arcs)
    // -------------------------------------------------------------------------
    function drawLuaAtomicFrame(t, camX, camY, yawSkew) {
      if (modeMix.lua <= 0.03) return;
      var a = modeMix.lua;
      var minG = 4.5, maxG = 10.5;
      var frameH = 18;
      var fN = projectIso(minG, minG, frameH, camX, camY, yawSkew);
      var fE = projectIso(maxG, minG, frameH, camX, camY, yawSkew);
      var fS = projectIso(maxG, maxG, frameH, camX, camY, yawSkew);
      var fW = projectIso(minG, maxG, frameH, camX, camY, yawSkew);

      ctx.save();
      ctx.setLineDash([6, 6]);
      ctx.lineDashOffset = reduceMotion ? 0 : -t * 24;
      ctx.strokeStyle = rgba(PAL.amberBright, 0.58 * a);
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(fN.x, fN.y);
      ctx.lineTo(fE.x, fE.y);
      ctx.lineTo(fS.x, fS.y);
      ctx.lineTo(fW.x, fW.y);
      ctx.closePath();
      ctx.stroke();
      ctx.setLineDash([]);

      // Vertical corner anchor pillars down to wafer floor
      var corners = [
        [minG, minG], [maxG, minG], [maxG, maxG], [minG, maxG]
      ];
      for (var c = 0; c < corners.length; c++) {
        var topP = projectIso(corners[c][0], corners[c][1], frameH, camX, camY, yawSkew);
        var botP = projectIso(corners[c][0], corners[c][1], 0, camX, camY, yawSkew);
        ctx.strokeStyle = rgba(PAL.amberBright, 0.42 * a);
        ctx.lineWidth = 1.1;
        ctx.beginPath();
        ctx.moveTo(topP.x, topP.y);
        ctx.lineTo(botP.x, botP.y);
        ctx.stroke();

        ctx.fillStyle = rgba(PAL.amberBright, 0.9 * a);
        ctx.beginPath();
        ctx.arc(topP.x, topP.y, 2.5, 0, Math.PI * 2);
        ctx.fill();
      }
      ctx.restore();
    }

    var arcSpawnTimer = 0;

    function updateAndDrawClusterArcs(dt, camX, camY, yawSkew) {
      var vis = Math.max(modeMix.cluster, 0.08);
      if (!reduceMotion && modeMix.cluster > 0.2) {
        arcSpawnTimer += dt;
        if (arcSpawnTimer > 0.55 && arcs.length < 8) {
          arcSpawnTimer = 0;
          var f = Math.floor(rand() * 3);
          var to = (f + 1 + Math.floor(rand() * 2)) % 3;
          spawnClusterArc(f, to, rand() < 0.65 ? PAL.violet : PAL.tealBright);
        }
      }

      for (var i = arcs.length - 1; i >= 0; i--) {
        var arc = arcs[i];
        if (!reduceMotion) {
          arc.t += arc.speed * dt;
          if (arc.t >= 1) {
            // Pop destination cell on landing!
            var lx = Math.max(0, Math.min(GRID - 1, Math.round(arc.bx)));
            var lz = Math.max(0, Math.min(GRID - 1, Math.round(arc.bz)));
            var lc = cells[cellIndex(lx, lz)];
            if (lc && modeMix.cluster > 0.25) {
              lc.v += 150;
              lc.heat = 1.0;
              lc.hitColor = arc.color.slice();
            }
            arcs.splice(i, 1);
            continue;
          }
        }

        if (modeMix.cluster < 0.04) continue;

        // Draw subtle dashed parabolic trajectory
        var steps = 20;
        ctx.beginPath();
        for (var s = 0; s <= steps; s++) {
          var u = s / steps;
          var gx = arc.ax + (arc.bx - arc.ax) * u;
          var gz = arc.az + (arc.bz - arc.az) * u;
          var elev = 10 + Math.sin(u * Math.PI) * arc.peak;
          var pt = projectIso(gx, gz, elev, camX, camY, yawSkew);
          if (s === 0) ctx.moveTo(pt.x, pt.y); else ctx.lineTo(pt.x, pt.y);
        }
        ctx.strokeStyle = rgba(arc.color, 0.24 * vis);
        ctx.lineWidth = 1.1;
        ctx.stroke();

        // Luminous trailing comet along the 3D arc
        var tailStart = Math.max(0, arc.t - 0.22);
        var cometSteps = 10;
        for (var cs = 0; cs < cometSteps; cs++) {
          var u0 = tailStart + (cs / cometSteps) * (arc.t - tailStart);
          var u1 = tailStart + ((cs + 1) / cometSteps) * (arc.t - tailStart);
          var p0 = projectIso(
            arc.ax + (arc.bx - arc.ax) * u0,
            arc.az + (arc.bz - arc.az) * u0,
            10 + Math.sin(u0 * Math.PI) * arc.peak,
            camX, camY, yawSkew
          );
          var p1 = projectIso(
            arc.ax + (arc.bx - arc.ax) * u1,
            arc.az + (arc.bz - arc.az) * u1,
            10 + Math.sin(u1 * Math.PI) * arc.peak,
            camX, camY, yawSkew
          );
          var fAlpha = ((cs + 1) / cometSteps) * 0.9 * vis;
          ctx.strokeStyle = rgba(arc.color, fAlpha);
          ctx.lineWidth = 2.2;
          ctx.beginPath();
          ctx.moveTo(p0.x, p0.y);
          ctx.lineTo(p1.x, p1.y);
          ctx.stroke();
        }

        // Comet head
        var headPt = projectIso(
          arc.ax + (arc.bx - arc.ax) * arc.t,
          arc.az + (arc.bz - arc.az) * arc.t,
          10 + Math.sin(arc.t * Math.PI) * arc.peak,
          camX, camY, yawSkew
        );
        var hg = ctx.createRadialGradient(headPt.x, headPt.y, 0.5, headPt.x, headPt.y, 10);
        hg.addColorStop(0, rgba(PAL.white, 0.95 * vis));
        hg.addColorStop(0.35, rgba(arc.color, 0.85 * vis));
        hg.addColorStop(1, rgba(arc.color, 0));
        ctx.fillStyle = hg;
        ctx.beginPath();
        ctx.arc(headPt.x, headPt.y, 10, 0, Math.PI * 2);
        ctx.fill();
      }
    }

    // -------------------------------------------------------------------------
    // Layer 5: Isometric Diamond Floor Ripples
    // -------------------------------------------------------------------------
    function updateAndDrawRipples(dt, camX, camY, yawSkew) {
      for (var i = ripples.length - 1; i >= 0; i--) {
        var rp = ripples[i];
        if (!reduceMotion) {
          rp.r += rp.speed * dt;
          if (rp.r >= rp.maxR) {
            ripples.splice(i, 1);
            continue;
          }
        }
        var progress = rp.r / rp.maxR;
        var fade = (1 - progress) * (1 - progress) * rp.alpha;

        var dN = projectIso(rp.gx - rp.r, rp.gz - rp.r, 1, camX, camY, yawSkew);
        var dE = projectIso(rp.gx + rp.r, rp.gz - rp.r, 1, camX, camY, yawSkew);
        var dS = projectIso(rp.gx + rp.r, rp.gz + rp.r, 1, camX, camY, yawSkew);
        var dW = projectIso(rp.gx - rp.r, rp.gz + rp.r, 1, camX, camY, yawSkew);

        ctx.strokeStyle = rgba(rp.color, fade * 0.65);
        ctx.lineWidth = Math.max(0.8, 2.0 * (1 - progress));
        ctx.beginPath();
        ctx.moveTo(dN.x, dN.y);
        ctx.lineTo(dE.x, dE.y);
        ctx.lineTo(dS.x, dS.y);
        ctx.lineTo(dW.x, dW.y);
        ctx.closePath();
        ctx.stroke();
      }
    }

    // -------------------------------------------------------------------------
    // Main Frame Simulation & Back-to-Front Painter Rendering
    // -------------------------------------------------------------------------
    var elapsed = 0;
    var lastNow = 0;
    var rafId = null;
    var isVisible = true;

    function renderFrame(dt) {
      elapsed += dt;
      var lerpRate = reduceMotion ? 1 : Math.min(1, dt * 4.5);

      pointer.x += (pointer.tx - pointer.x) * lerpRate;
      pointer.y += (pointer.ty - pointer.y) * lerpRate;
      scrollShift.current += (scrollShift.target - scrollShift.current) * lerpRate;

      var targetMode = previewMode || activeMode;
      var targetColor = MODE_COLORS[targetMode] || PAL.tealBright;
      modeColorCurrent = lerpRgb(modeColorCurrent, targetColor, reduceMotion ? 1 : Math.min(1, dt * 4.8));

      for (var mk in modeMix) {
        var tgt = mk === targetMode ? 1 : 0;
        modeMix[mk] += (tgt - modeMix[mk]) * (reduceMotion ? 1 : Math.min(1, dt * 5.0));
      }

      var camX = -pointer.x * 20;
      var camY = -pointer.y * 14 - scrollShift.current * 42;
      var yawSkew = pointer.x * 0.06 + (reduceMotion ? 0 : Math.sin(elapsed * 0.18) * 0.025);

      if (pointer.active) {
        var pg = screenToGrid(pointer.sx, pointer.sy, camX, camY);
        pointer.gx = pg.gx;
        pointer.gz = pg.gz;
      }

      // Compute Lua atomic raster step (0..35 inside 6x6 lock frame 5..10)
      var luaStep = Math.floor((elapsed * 9) % 36);
      var luaX = 5 + (luaStep % 6);
      var luaZ = 5 + Math.floor(luaStep / 6);

      // Update every memory cell's target elevation & spring physics
      for (var i = 0; i < cells.length; i++) {
        var c = cells[i];

        // Gentle organic breathing wave across the obsidian silicon surface
        var targetH = 1.6 + Math.sin(elapsed * 1.15 + c.gx * 0.45 + c.gz * 0.35 + c.phase * 0.4) * 1.8;
        var modeHeat = 0;

        // 1. RESP mode: elevated hot-key batched spires framing the viewport
        if (modeMix.resp > 0.02) {
          for (var s = 0; s < HOT_SPIRES.length; s++) {
            var sp = HOT_SPIRES[s];
            if (sp.gx === c.gx && sp.gz === c.gz) {
              var pulse = 0.72 + 0.28 * Math.sin(elapsed * 2.6 + s * 1.1);
              targetH += 28 * sp.weight * pulse * modeMix.resp;
              modeHeat = Math.max(modeHeat, 0.62 * sp.weight * pulse * modeMix.resp);
            }
          }
        }

        // 2. REST mode: sweeping synchronized HTTP kinetic scanline wave
        if (modeMix.rest > 0.02) {
          var wavePos = ((elapsed * 4.2) % (GRID + 6)) - 3;
          var distW = Math.abs(c.gx - wavePos);
          if (distW < 2.4) {
            var wFactor = (1 - distW / 2.4);
            wFactor = wFactor * wFactor;
            targetH += 22 * wFactor * modeMix.rest;
            modeHeat = Math.max(modeHeat, 0.72 * wFactor * modeMix.rest);
          }
        }

        // 3. LUA mode: locked 6x6 atomic zone with deterministic execution cursor
        if (modeMix.lua > 0.02) {
          if (c.gx >= 5 && c.gx <= 10 && c.gz >= 5 && c.gz <= 10) {
            targetH += 9 * modeMix.lua;
            modeHeat = Math.max(modeHeat, 0.26 * modeMix.lua);
            if (c.gx === luaX && c.gz === luaZ) {
              targetH += 20 * modeMix.lua;
              modeHeat = Math.max(modeHeat, 0.95 * modeMix.lua);
            }
          }
        }

        // 4. CLUSTER mode: 3 distinct elevated shard islands + dark trenches
        if (modeMix.cluster > 0.02) {
          if (c.island >= 0) {
            var islandWave = 0.8 + 0.2 * Math.sin(elapsed * 1.8 + c.island * 2.1 + c.phase * 0.3);
            targetH += 14 * islandWave * modeMix.cluster;
            modeHeat = Math.max(modeHeat, 0.30 * islandWave * modeMix.cluster);
          } else {
            targetH *= (1 - 0.7 * modeMix.cluster);
          }
        }

        // Magnetic cursor hover lift
        if (pointer.active && !reduceMotion) {
          var cdx = c.gx - pointer.gx;
          var cdz = c.gz - pointer.gz;
          var cd2 = cdx * cdx + cdz * cdz;
          if (cd2 < 7.5) {
            var cf = 1 - Math.sqrt(cd2) / Math.sqrt(7.5);
            cf = cf * cf;
            targetH += cf * 24;
            modeHeat = Math.max(modeHeat, cf * 0.78);
          }
        }

        // Expanding diamond shockwave impulse
        for (var ri = 0; ri < ripples.length; ri++) {
          var rp = ripples[ri];
          var dMan = Math.max(Math.abs(c.gx - rp.gx), Math.abs(c.gz - rp.gz));
          var band = Math.abs(dMan - rp.r);
          if (band < 1.15) {
            var rf = (1 - band / 1.15) * (1 - rp.r / rp.maxR);
            targetH += rf * 26;
            c.heat = Math.max(c.heat, rf * 0.92);
            c.hitColor = rp.color.slice();
          }
        }

        // Keep the central headline zone subtly lower so typography stays razor-crisp
        var centerQuiet = Math.max(0, 1 - (Math.hypot(c.gx - HALF, c.gz - (HALF - 0.8)) / 4.2));
        targetH *= (1 - centerQuiet * 0.58);

        if (reduceMotion) {
          c.h = targetH;
          c.heat = modeHeat;
        } else {
          // Spring-damped vertical kinematics
          var force = (targetH - c.h) * 42;
          c.v = (c.v + force * dt) * Math.pow(0.06, dt);
          c.h = Math.max(0, c.h + c.v * dt);
          c.heat = Math.max(modeHeat, c.heat - dt * 1.15);
        }
      }

      // Clear & draw layers
      ctx.clearRect(0, 0, width, height);

      drawAtmosphere(elapsed, camX, camY);
      drawBusGrooves(camX, camY, yawSkew);
      updateAndDrawRipples(dt, camX, camY, yawSkew);

      // Painter's algorithm back-to-front by (gx + gz)
      for (var sum = 0; sum <= (GRID - 1) * 2; sum++) {
        var gxStart = Math.max(0, sum - (GRID - 1));
        var gxEnd = Math.min(GRID - 1, sum);
        for (var gx = gxStart; gx <= gxEnd; gx++) {
          var gz = sum - gx;
          var cell = cells[cellIndex(gx, gz)];

          // Soft outer edge fade so the silicon wafer dissolves cleanly into obsidian
          var edgeFade = Math.max(0, Math.min(1, 1.32 - cell.dist * 0.85));
          if (edgeFade <= 0.02) continue;

          // Blend hit color with active mode color
          var col = cell.heat > 0.35
            ? lerpRgb(modeColorCurrent, cell.hitColor, 0.55)
            : modeColorCurrent;

          drawCellPrism(cell.gx, cell.gz, cell.h, cell.heat, col, edgeFade, camX, camY, yawSkew);
        }
      }

      updateAndDrawTrains(dt, camX, camY, yawSkew);
      drawLuaAtomicFrame(elapsed, camX, camY, yawSkew);
      updateAndDrawClusterArcs(dt, camX, camY, yawSkew);
    }

    function tick(now) {
      if (!isVisible || document.hidden) {
        rafId = null;
        return;
      }
      var dt = lastNow ? Math.min(0.05, (now - lastNow) / 1000) : 0.016;
      lastNow = now;
      renderFrame(dt);
      rafId = window.requestAnimationFrame(tick);
    }

    function start() {
      if (reduceMotion) {
        renderFrame(0);
        return;
      }
      if (!rafId && isVisible && !document.hidden) {
        lastNow = 0;
        rafId = window.requestAnimationFrame(tick);
      }
    }

    function stop() {
      if (rafId) {
        window.cancelAnimationFrame(rafId);
        rafId = null;
      }
    }

    var visibility = null;
    if (typeof IntersectionObserver !== "undefined" && hero) {
      visibility = new IntersectionObserver(function (entries) {
        var last = entries[entries.length - 1];
        isVisible = !!last && last.isIntersecting;
        if (isVisible) start(); else stop();
      }, { threshold: 0.01 });
      visibility.observe(hero);
    }

    function onVisibilityChange() {
      if (document.hidden) stop(); else start();
    }
    document.addEventListener("visibilitychange", onVisibilityChange);

    var resizeTimer = null;
    function onResize() {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(function () {
        resize();
        if (reduceMotion) renderFrame(0);
      }, 80);
    }
    window.addEventListener("resize", onResize, { passive: true });

    var sizes = null;
    if (typeof ResizeObserver !== "undefined") {
      sizes = new ResizeObserver(function () {
        if (getComputedStyle(container).position !== "absolute") return;
        var rect = container.getBoundingClientRect();
        if (Math.max(320, rect.width) !== width || Math.max(520, rect.height) !== height) onResize();
      });
      sizes.observe(container);
    }

    container.setAttribute("data-mode", activeMode);
    container.classList.add("is-immersive");
    start();

    return function () {
      stop();
      isVisible = false;
      clearTimeout(resizeTimer);
      if (visibility) visibility.disconnect();
      if (sizes) sizes.disconnect();
      window.removeEventListener("scroll", updateScroll);
      window.removeEventListener("resize", onResize);
      document.removeEventListener("visibilitychange", onVisibilityChange);
      if (window.__kvHero === api) window.__kvHero = null;
    };
  }

  sync();
  document.addEventListener("soli:load", sync);
})();
