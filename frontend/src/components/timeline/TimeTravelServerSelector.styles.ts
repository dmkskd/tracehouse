import { css } from '@emotion/css';

/** Time Travel server selector: the segment layout used for single-server clusters. */
export const serverSelectorStyle = css`
& .tt-server-tabs { flex-wrap: wrap; }
& .tt-server-tabs button { overflow-wrap: anywhere; white-space: normal; }
`;
