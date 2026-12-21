import { useEffect, useId, useRef, useState, type KeyboardEvent } from 'react';

/**
 * Open state and closing rules for a trigger + panel dropdown (styled by `dropdownStyle`): opening focuses the search
 * field; a pointer or focus outside `rootRef` closes it; Escape closes it and returns focus to the trigger.
 */
export function useDropdown() {
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const searchRef = useRef<HTMLInputElement>(null);
  const panelId = useId();

  useEffect(() => {
    if (!open) return;
    searchRef.current?.focus();
    let pointerInside = false;
    let releaseTimer: ReturnType<typeof setTimeout> | undefined;
    const closeOutside = (event: PointerEvent) => {
      clearTimeout(releaseTimer);
      pointerInside = !!rootRef.current?.contains(event.target as Node);
      if (!pointerInside) setOpen(false);
    };
    const closeOnFocusOutside = (event: FocusEvent) => {
      // Safari can move focus out of the search field without focusing the
      // clicked option. Keep that option mounted until its click completes.
      if (pointerInside) return;
      if (!rootRef.current?.contains(event.target as Node)) setOpen(false);
    };
    const releasePointer = () => {
      clearTimeout(releaseTimer);
      releaseTimer = setTimeout(() => { pointerInside = false; }, 0);
    };
    document.addEventListener('pointerdown', closeOutside, true);
    document.addEventListener('pointerup', releasePointer, true);
    document.addEventListener('pointercancel', releasePointer, true);
    document.addEventListener('focusin', closeOnFocusOutside);
    return () => {
      clearTimeout(releaseTimer);
      document.removeEventListener('pointerdown', closeOutside, true);
      document.removeEventListener('pointerup', releasePointer, true);
      document.removeEventListener('pointercancel', releasePointer, true);
      document.removeEventListener('focusin', closeOnFocusOutside);
    };
  }, [open]);

  const onKeyDown = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || !open) return;
    event.stopPropagation();
    setOpen(false);
    triggerRef.current?.focus();
  };

  return { open, setOpen, rootRef, triggerRef, searchRef, panelId, onKeyDown };
}
