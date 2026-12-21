import type { TableState } from '@tracehouse/core';

/** Size groups, L0 to ≥10 GiB: one hue each so a block's size group reads without the legend. */
export const COLOURS = ['#e0a33a', '#9fd3b4', '#4fa79a', '#4a7fc1', '#2f4b8f', '#6a4c93'];
/** Failed merge attempts per size group: shades of red, light (L0) to dark (≥10 GiB). */
export const FAILED = ['#f4b4bb', '#ea8f99', '#dc6876', '#c64c59', '#9a3340', '#6a1d27'];
/** Merge attempts whose largest source part has an unknown size. */
export const UNKNOWN = '#c3c8d2';
/** Table and partition state against parts_to_delay_insert: bad, warn, ok. */
export const STATE_COLOURS: Record<TableState, string> = { bad: '#c64c59', warn: '#a87525', ok: '#278d81' };
export const RED = '#c64c59', AMBER = '#a87525';
