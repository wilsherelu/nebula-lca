const paths = {
  plus: "M5 12h14M12 5v14",
  import: "M10 4H5a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h5M21 12H9m5-5-5 5 5 5",
  fit: "M4 9V5a1 1 0 0 1 1-1h4m6 0h4a1 1 0 0 1 1 1v4m0 6v4a1 1 0 0 1-1 1h-4m-6 0H5a1 1 0 0 1-1-1v-4",
  link: "M10 13a5 5 0 0 0 7 .1l3-3A5 5 0 0 0 13 3l-2 2M14 11a5 5 0 0 0-7-.1l-3 3A5 5 0 0 0 11 21l2-2",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0Zm-2 5 6 6",
  undo: "M9 4 3 10l6 6M4 10h10a7 7 0 0 1 7 7v2",
  redo: "m15 4 6 6-6 6m5-6H10a7 7 0 0 0-7 7v2",
  hand: "M6.8 12.5V5.8a1.6 1.6 0 1 1 3.2 0V3.5a1.6 1.6 0 1 1 3.2 0v1.9a1.6 1.6 0 0 1 3.2 0v2a1.6 1.6 0 0 1 3.2 0v6.9c0 4.4-2.7 7.2-7.1 7.2-2.7 0-4.7-1.2-6.2-3.4L2.9 13a1.7 1.7 0 0 1 2.6-2.1l3 3.1M10 5v5m3.2-5v5m3.2-3v4",
  cursor: "m5 3 15 9-7 1 4 7-3 1-4-7-5 5Z",
  preferences: "M3 6h5m4 0h9M3 12h11m4 0h3M3 18h3m4 0h11M12 6a2 2 0 1 1-4 0 2 2 0 1 1 4 0ZM18 12a2 2 0 1 1-4 0 2 2 0 1 1 4 0ZM10 18a2 2 0 1 1-4 0 2 2 0 1 1 4 0Z",
  target: "M20 12a8 8 0 1 1-16 0 8 8 0 1 1 16 0Zm-5 0a3 3 0 1 1-6 0 3 3 0 1 1 6 0ZM12 2v3m0 14v3M2 12h3m14 0h3",
  edit: "M4 16 16 4a2.8 2.8 0 0 1 4 4L8 20l-5 1Zm10-10 4 4",
  visible: "M2 12S5.5 5 12 5s10 7 10 7-3.5 7-10 7S2 12 2 12Zm13 0a3 3 0 1 1-6 0 3 3 0 1 1 6 0Z",
  hidden: "M3 3l18 18M9 5.5c.8-.3 1.8-.5 3-.5 6.5 0 10 7 10 7s-1 2-3 3.8M6 7C3.4 9 2 12 2 12s3.5 7 10 7c1.8 0 3.2-.5 4.5-1.2M10 10a3 3 0 0 0 4 4",
};

export function CanvasIcon({ name }: { name: keyof typeof paths }) {
  return (
    <svg width="18" height="18" viewBox="0 0 24 24" stroke="currentColor" fill="none"
      strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d={paths[name]} />
    </svg>
  );
}
