import React, { useState } from "react";
import { H3Cell } from "../types";

interface H3HexMapProps {
  cells: H3Cell[];
}

function hexPoints(cx: number, cy: number, r: number): string {
  const pts: string[] = [];
  for (let i = 0; i < 6; i++) {
    const angle = (Math.PI / 180) * (60 * i - 30);
    pts.push(`${(cx + r * Math.cos(angle)).toFixed(1)},${(cy + r * Math.sin(angle)).toFixed(1)}`);
  }
  return pts.join(" ");
}

export const H3HexMap: React.FC<H3HexMapProps> = ({ cells }) => {
  const [hovered, setHovered] = useState<H3Cell | null>(null);

  // Project lat/lng into SVG 600x260 viewBox
  const width = 600;
  const height = 250;
  const minLng = -10;
  const maxLng = 112;
  const minLat = -2;
  const maxLat = 55;

  const project = (lat: number, lng: number) => {
    const x = 30 + ((lng - minLng) / (maxLng - minLng)) * (width - 60);
    const y = height - 24 - ((lat - minLat) / (maxLat - minLat)) * (height - 48);
    return { x, y };
  };

  const maxImp = Math.max(1, ...cells.map((c) => c.impressions));

  return (
    <div className="relative rounded-xl border border-slate-800 bg-slate-950/70 p-3">
      <svg viewBox={`0 0 ${width} ${height}`} className="w-full h-56">
        <defs>
          <radialGradient id="bgGlow" cx="50%" cy="50%" r="60%">
            <stop offset="0%" stopColor="#0f172a" />
            <stop offset="100%" stopColor="#020617" />
          </radialGradient>
        </defs>
        <rect width={width} height={height} rx="10" fill="url(#bgGlow)" />

        {/* Subtle grid lines */}
        {[60, 120, 180].map((y) => (
          <line key={y} x1="16" y1={y} x2={width - 16} y2={y} stroke="#1e293b" strokeDasharray="3 4" strokeWidth="0.7" />
        ))}

        {cells.map((c) => {
          const { x, y } = project(c.lat, c.lng);
          const ratio = c.impressions / maxImp;
          const r = 6 + ratio * 11;
          const isHot = c.actual_ctr > 16;
          const fill = isHot ? "#f43f5e" : ratio > 0.5 ? "#38bdf8" : "#6366f1";
          return (
            <g
              key={c.h3_index}
              className="cursor-pointer transition-transform"
              onMouseEnter={() => setHovered(c)}
              onMouseLeave={() => setHovered(null)}
            >
              <polygon
                points={hexPoints(x, y, r)}
                fill={fill}
                fillOpacity={0.28 + ratio * 0.55}
                stroke={fill}
                strokeWidth="1.2"
              />
            </g>
          );
        })}
      </svg>

      {hovered ? (
        <div className="mt-2 flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-900/90 px-3 py-1.5 text-xs">
          <span className="font-semibold text-sky-300">{hovered.city}</span>
          <span className="font-mono text-slate-400">{hovered.h3_index}</span>
          <span>Impr: <strong className="text-white">{hovered.impressions.toLocaleString()}</strong></span>
          <span>CTR: <strong className="text-emerald-400">{hovered.actual_ctr}%</strong></span>
          <span>Pred: <strong className="text-purple-400">{hovered.pred_ctr}%</strong></span>
        </div>
      ) : (
        <div className="mt-2 flex items-center justify-between text-[11px] text-slate-400 px-1">
          <span>Active H3 Res-7 Hexagons: <strong className="text-slate-200">{cells.length}</strong></span>
          <span>Hover any H3 hex for live CTR &amp; volume</span>
        </div>
      )}
    </div>
  );
};
