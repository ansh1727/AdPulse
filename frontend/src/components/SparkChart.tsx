import React from "react";

interface SparkChartProps {
  data: number[];
  secondaryData?: number[];
  color?: string;
  secondaryColor?: string;
  height?: number;
  label?: string;
  unit?: string;
}

export const SparkChart: React.FC<SparkChartProps> = ({
  data,
  secondaryData,
  color = "#38bdf8",
  secondaryColor = "#a855f7",
  height = 84,
  unit = "",
}) => {
  const width = 320;
  const pad = 6;
  const allVals = [...data, ...(secondaryData ?? [])];
  const maxVal = Math.max(1, ...allVals);
  const minVal = Math.min(0, ...allVals);
  const range = Math.max(1e-6, maxVal - minVal);

  const toPoints = (arr: number[]) => {
    if (arr.length === 0) return "";
    if (arr.length === 1) return `${pad},${height / 2} ${width - pad},${height / 2}`;
    return arr
      .map((v, i) => {
        const x = pad + (i / (arr.length - 1)) * (width - pad * 2);
        const y = height - pad - ((v - minVal) / range) * (height - pad * 2);
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
  };

  const pts = toPoints(data);
  const secPts = secondaryData ? toPoints(secondaryData) : "";
  const latest = data.length > 0 ? data[data.length - 1] : 0;

  return (
    <div className="w-full">
      <svg viewBox={`0 0 ${width} ${height}`} className="w-full overflow-visible">
        <defs>
          <linearGradient id={`grad-${color.replace("#", "")}`} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={color} stopOpacity="0.28" />
            <stop offset="100%" stopColor={color} stopOpacity="0.0" />
          </linearGradient>
        </defs>
        {pts && (
          <>
            <polygon
              fill={`url(#grad-${color.replace("#", "")})`}
              points={`${pad},${height - pad} ${pts} ${width - pad},${height - pad}`}
            />
            <polyline fill="none" stroke={color} strokeWidth="2.2" strokeLinecap="round" points={pts} />
          </>
        )}
        {secPts && (
          <polyline
            fill="none"
            stroke={secondaryColor}
            strokeWidth="1.8"
            strokeDasharray="4 3"
            strokeLinecap="round"
            points={secPts}
          />
        )}
      </svg>
      <div className="mt-1 flex items-center justify-between text-[11px] text-slate-400">
        <span>Peak: {maxVal.toFixed(1)}{unit}</span>
        <span className="font-mono text-slate-200">Now: {latest.toFixed(1)}{unit}</span>
      </div>
    </div>
  );
};
