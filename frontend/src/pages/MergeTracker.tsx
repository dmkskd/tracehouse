/**
 * MergeTracker Page - Main page for merge tracking
 * 
 * This page wraps the MergeTrackerView component and provides the main
 * entry point for the merge tracking feature.
 * 
 */

import React from 'react';
import { MergeTrackerView } from '../components/merge/MergeTracker';
import { useLinkArrival } from '../hooks/useReturnToOrigin';

export const MergeTracker: React.FC = () => {
  // A link from Part flow (a Merges tab) to a merge or the Merges list opens a fresh view, as a link from another page does.
  const visit = useLinkArrival();
  return <MergeTrackerView key={visit} />;
};

export default MergeTracker;
