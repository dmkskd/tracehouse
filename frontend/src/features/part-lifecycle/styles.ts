import { css } from '@emotion/css';

export const page = css`
  flex: 1; overflow: auto; min-height: 0; padding: 12px 24px 32px;
  color: var(--text-primary); font-size: 13px;
  h2 { margin: 0 0 6px; font-size: 19px; }
  h3 { margin: 0 0 12px; font-size: 14px; }
  p { margin: 8px 0; line-height: 1.6; }
  button, select, input { font: inherit; color: var(--text-primary); background: var(--bg-secondary); border: 1px solid var(--border-primary); border-radius: 5px; padding: 7px 10px; }
  button { cursor: pointer; }
  button:disabled { opacity: .45; cursor: default; }
  button[aria-pressed='true'] { border-color: #4785e6; background: rgba(71,133,230,.12); }
  button:focus-visible, select:focus-visible, input:focus-visible { outline: 2px solid #4785e6; outline-offset: 2px; }
  label { display: flex; align-items: center; gap: 8px; }
  small { color: var(--text-muted); }
  pre { white-space: pre-wrap; overflow-wrap: anywhere; font-size: 12px; }
  table { width: 100%; border-collapse: collapse; font-size: 12px; }
  th, td { text-align: left; vertical-align: top; border-bottom: 1px solid var(--border-primary); padding: 9px 10px; }
  th { color: var(--text-muted); font-weight: 500; }
  @media (max-width: 700px) { padding: 14px 12px; }
`;
export const toolbar = css`display: flex; align-items: center; flex-wrap: wrap; gap: 8px; margin: 8px 0; select { max-width: min(370px, 85vw); }`;
export const muted = css`color: var(--text-muted);`;
export const notice = css`border-left: 3px solid #8b65d7; padding: 8px 12px; margin: 12px 0; background: rgba(139,101,215,.06); line-height: 1.6;`;
export const errorNotice = css`border-left: 3px solid #cf485a; padding: 8px 12px; margin: 10px 0; overflow-wrap: anywhere;`;
export const summary = css`display: flex; flex-wrap: wrap; gap: 22px; padding: 14px 0; margin-bottom: 12px; border-block: 1px solid var(--border-primary); span { color: var(--text-muted); } strong { display: block; color: var(--text-primary); font-size: 21px; margin: 6px 0; }`;
export const canvas = css`overflow-x: auto; svg { display: block; width: 100%; min-width: 1100px; } [role='button'] { cursor: pointer; outline: none; } [role='button']:focus-visible { outline: 2px solid #4785e6; } @media (prefers-reduced-motion: reduce) { .flow-packet { display: none; } }`;
export const compactSummary = css`display: flex; flex-wrap: wrap; align-items: center; gap: 8px 22px; margin: 10px 0 0; padding-top: 10px; border-top: 1px solid var(--border-primary); font-size: 12px; color: var(--text-muted); strong { color: var(--text-primary); font-size: 14px; font-weight: 600; margin-right: 5px; }`;
export const details = css`display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 20px; margin: 20px 0; > section { border: 1px solid var(--border-primary); border-radius: 6px; padding: 16px; min-width: 0; } dl { margin: 0; } dt { color: var(--text-muted); } dd { margin: 3px 0 12px; } @media (max-width: 900px) { grid-template-columns: 1fr; }`;
export const partitionLink = css`&& { padding: 0; border: none; background: transparent; color: #4785e6; text-align: left; font-size: 12px; overflow-wrap: anywhere; }`;
export const replicaChoices = css`display: flex; flex-wrap: wrap; gap: 5px; button { font-size: 10px; padding: 3px 6px; }`;
