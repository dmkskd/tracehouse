import { describe, expect, it } from 'vitest';
import { isPinDismissPress } from '../pinDismissal';

function page() {
  document.body.innerHTML = `
    <div id="root">
      <div id="header"><span id="title">Time Travel</span><button id="tab"><span id="tab-label">Memory</span></button></div>
      <div id="chart" data-pin-scope><svg><rect id="plot"/></svg></div>
      <div id="ops" data-pin-scope><table><tr><td id="row">SELECT 1</td></tr></table></div>
      <div id="gap"></div>
    </div>
    <div id="portal"><div id="modal">details</div></div>`;
  const $ = (id: string) => document.getElementById(id)!;
  return { root: $('root'), $ };
}

describe('isPinDismissPress', () => {
  it('unpins on blank page surface', () => {
    const { root, $ } = page();
    expect(isPinDismissPress($('gap'), root)).toBe(true);
    expect(isPinDismissPress($('title'), root)).toBe(true);
    expect(isPinDismissPress(root, root)).toBe(true);
  });

  it('keeps the pin inside pin scopes, on controls, and outside the page root', () => {
    const { root, $ } = page();
    expect(isPinDismissPress($('plot'), root)).toBe(false);
    expect(isPinDismissPress($('row'), root)).toBe(false);
    expect(isPinDismissPress($('tab-label'), root)).toBe(false);
    expect(isPinDismissPress($('modal'), root)).toBe(false);
    expect(isPinDismissPress(null, root)).toBe(false);
  });
});
