'use client';

// SPDX-License-Identifier: AGPL-3.0-only

import { useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { createPortal } from 'react-dom';

/** Gap between the trigger and the panel, and the panel's margin from the
 *  viewport edges, in px. */
const GAP = 6;
const EDGE = 8;

/** A hover (and keyboard focus) panel for a table cell.
 *
 *  The panel is drawn in a portal on document.body with fixed positioning.
 *  Drawn inside the cell, as it used to be, the tables' horizontal scroll
 *  containers clipped it and the header row and the page's sticky header sat
 *  on top of it, so the first row's panel was hidden. It opens above the cell
 *  and flips below when there is no room above; it is clamped to the viewport
 *  sideways. */
export default function HoverTip({ tip, children, className = '' }: {
  tip: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  const anchor = useRef<HTMLSpanElement>(null);
  const panel = useRef<HTMLSpanElement>(null);
  const [open, setOpen] = useState(false);
  const [pos, setPos] = useState<{ top: number; left: number } | null>(null);

  useLayoutEffect(() => {
    if (!open) { setPos(null); return; }
    const place = () => {
      const a = anchor.current?.getBoundingClientRect();
      const p = panel.current?.getBoundingClientRect();
      if (!a || !p) return;
      const above = a.top - GAP - p.height;
      const top = above >= EDGE ? above : a.bottom + GAP;
      const left = Math.max(EDGE, Math.min(a.left, window.innerWidth - p.width - EDGE));
      setPos({ top, left });
    };
    place();
    // The page or a table can scroll under a pointer that does not move.
    window.addEventListener('scroll', place, true);
    window.addEventListener('resize', place);
    return () => {
      window.removeEventListener('scroll', place, true);
      window.removeEventListener('resize', place);
    };
  }, [open]);

  return (
    <span
      ref={anchor}
      className={`inline-block ${className}`}
      onMouseEnter={() => setOpen(true)}
      onMouseLeave={() => setOpen(false)}
      onFocus={() => setOpen(true)}
      onBlur={() => setOpen(false)}
    >
      {children}
      {open && typeof document !== 'undefined' && createPortal(
        <span
          ref={panel}
          aria-hidden="true"
          style={{ position: 'fixed', top: pos?.top ?? 0, left: pos?.left ?? 0, visibility: pos ? 'visible' : 'hidden' }}
          className="pointer-events-none select-none z-[100] block w-max max-w-xs rounded-md px-2.5 py-1.5 bg-[#1e1e35] border border-[#2e2e4e] text-gray-200 text-[11px] font-mono leading-snug shadow-lg shadow-black/60 whitespace-pre-wrap break-words"
        >
          {tip}
        </span>,
        document.body,
      )}
    </span>
  );
}
