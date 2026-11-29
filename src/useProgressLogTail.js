import { useEffect, useRef } from 'react';

export function useProgressLogTail(newestKey) {
  const ref = useRef(null);
  const followLatest = useRef(true);

  useEffect(() => {
    const log = ref.current;
    if (!log || newestKey === undefined) {
      followLatest.current = true;
    } else if (followLatest.current) {
      log.scrollTop = log.scrollHeight;
    }
  }, [newestKey]);

  function onScroll(event) {
    const log = event.currentTarget;
    followLatest.current = log.scrollHeight - log.clientHeight - log.scrollTop <= 32;
  }

  return { ref, onScroll };
}
