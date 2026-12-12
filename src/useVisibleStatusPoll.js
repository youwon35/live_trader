import { useEffect, useRef } from "react";
import { createVisibleStatusPoll } from "./visibleStatusPoll.js";

export function useVisibleStatusPoll(refresh, intervalMs, activeView, observationRequired, invalidate) {
  const observer = useRef(null);
  useEffect(() => {
    const poll = createVisibleStatusPoll({ refresh, intervalMs, activeView, observationRequired, invalidate });
    observer.current = poll;
    return () => {
      poll.dispose();
      observer.current = null;
    };
  }, [refresh, intervalMs, invalidate]);
  useEffect(() => {
    observer.current?.update({ activeView, observationRequired });
  }, [activeView, observationRequired]);
}
