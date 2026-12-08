import { TimeTravelControls } from '../timeline/TimeTravelControls';

interface Props {
  hosts: readonly string[];
  selectedHosts: readonly string[];
  onSelectedHostsChange: (hosts: string[]) => void;
  perServerView: boolean;
  onPerServerViewChange: (split: boolean) => void;
}

/** Time Travel server picker and layout segments, in dark theme for the arena header. */
export function ArenaServerControls(props: Props) {
  if (props.hosts.length < 2) return null;
  return (
    <div className="theme-dark">
      <TimeTravelControls {...props} splitAvailable />
    </div>
  );
}
