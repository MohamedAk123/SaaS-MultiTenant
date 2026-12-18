'use client';

import { useEffect, useRef, useState } from 'react';

// Each line samples the same moving surface at a different depth.
function elevation(x, depth, phase) {
  const ridge = .30 + .27 * x + .1 * Math.sin(5 * x + phase * .55);
  const distance = (depth - ridge) * 4.8;
  const crest = .34 + .63 * Math.exp(-((x - .64 - .07 * Math.sin(phase * .5)) ** 2) * 19);
  return crest * Math.exp(-distance * distance) + .065 * Math.sin(9 * x - 4 * depth + phase);
}

export function Relief({ variant }) {
  const canvas = useRef(null);
  const elapsed = useRef(0);
  const playback = useRef({ paused: false, sync: null });
  const [paused, setPaused] = useState(false);

  useEffect(() => {
    const surface = canvas.current;
    const ctx = surface.getContext('2d');
    if (!ctx) return;
    const region = surface.parentElement.parentElement;
    const preference = window.matchMedia('(prefers-reduced-motion: reduce)');
    let inView = false, frame = 0, previous = null;
    let width = 0, height = 0, ink;
    let targetX = 0, targetY = 0, offsetX = 0, offsetY = 0;
    const layers = 50, samples = 96;
    function draw() {
      const phase = elapsed.current * .00048;
      ctx.clearRect(0, 0, width, height);
      ctx.strokeStyle = ink;
      const baseline = variant === 'cover' ? .73 : .65;
      const amplitude = variant === 'cover' ? .38 : .54;
      const y = (x, depth) => height * (baseline + .24 * depth - .08 * x - amplitude * elevation(x, depth, phase)) + offsetY * (depth - .25);
      for (let line = 0; line < layers; line++) {
        const depth = line / (layers - 1);
        const projectX = x => width * x + offsetX * (depth - .5);
        ctx.globalAlpha = .20 + .42 * Math.sin(Math.PI * depth);
        ctx.beginPath();
        for (let i = 0; i <= samples; i++) {
          const x = i / samples * 1.1 - .05;
          if (i === 0) ctx.moveTo(projectX(x), y(x, depth));
          else ctx.lineTo(projectX(x), y(x, depth));
        }
        ctx.stroke();
        if (line % 11 === 4) {
          const x = (elapsed.current * .000075 + line * .074) % 1.12 - .06;
          ctx.globalAlpha = .85;
          ctx.fillStyle = '#e1e7ff';
          ctx.beginPath();
          ctx.arc(projectX(x), y(x, depth), 1.8, 0, Math.PI * 2);
          ctx.fill();
        }
      }
      ctx.globalAlpha = 1;
      surface.dataset.ready = 'true';
    }
    function tick(now) {
      if (previous === null || now - previous >= 32) {
        if (previous !== null) elapsed.current += Math.min(65, now - previous);
        previous = now;
        offsetX += (targetX - offsetX) * .12;
        offsetY += (targetY - offsetY) * .12;
        draw();
      }
      frame = requestAnimationFrame(tick);
    }
    function sync() {
      cancelAnimationFrame(frame);
      previous = null;
      if (!width || !height || !inView || document.hidden || preference.matches) return;
      if (playback.current.paused) draw();
      else frame = requestAnimationFrame(tick);
    }
    const size = new ResizeObserver(([entry]) => {
      ({ width, height } = entry.contentRect);
      const scale = Math.min(window.devicePixelRatio || 1, 1.5);
      surface.width = Math.round(width * scale);
      surface.height = Math.round(height * scale);
      ctx.setTransform(scale, 0, 0, scale, 0, 0);
      ink = ctx.createLinearGradient(0, 0, Math.max(1, width), 0);
      ink.addColorStop(0, '#56dbdd');
      ink.addColorStop(.52, '#a8b5ff');
      ink.addColorStop(1, '#df9dff');
      sync();
    });
    const visibility = new IntersectionObserver(([entry]) => { inView = entry.isIntersecting; sync(); });
    function point(event) {
      if (event.pointerType !== 'mouse' || playback.current.paused || preference.matches) return;
      const bounds = region.getBoundingClientRect();
      targetX = ((event.clientX - bounds.left) / bounds.width - .5) * 36;
      targetY = ((event.clientY - bounds.top) / bounds.height - .5) * 40;
    }
    function reset() { targetX = 0; targetY = 0; }
    playback.current.sync = sync;
    size.observe(surface);
    visibility.observe(region);
    document.addEventListener('visibilitychange', sync);
    preference.addEventListener('change', sync);
    region.addEventListener('pointermove', point);
    region.addEventListener('pointerleave', reset);
    return () => {
      playback.current.sync = null;
      cancelAnimationFrame(frame);
      size.disconnect();
      visibility.disconnect();
      document.removeEventListener('visibilitychange', sync);
      preference.removeEventListener('change', sync);
      region.removeEventListener('pointermove', point);
      region.removeEventListener('pointerleave', reset);
    };
  }, [variant]);

  useEffect(() => {
    playback.current.paused = paused;
    playback.current.sync?.();
  }, [paused]);

  const label = paused ? 'Reprendre l’animation du relief' : 'Mettre le relief en pause';
  return <>
    <div className={variant === 'cover' ? 'cover-art' : 'view-art'} aria-hidden="true"><canvas ref={canvas} className="relief-surface"/></div>
    <button type="button" className="relief-control" onClick={() => setPaused(value => !value)} aria-label={label} title={label}>
      <svg aria-hidden="true" width="14" height="14" viewBox="0 0 16 16" fill="currentColor">{paused ? <path d="M4 2.5 13 8l-9 5.5z"/> : <path d="M4 3h3v10H4zm5 0h3v10H9z"/>}</svg>
    </button>
  </>;
}
