/**
 * SQL expressions over a ProfileEvents map (system.query_log, part_log,
 * processes, query_thread_log, tracehouse.processes_history), shared so every
 * view reports the same number for the same operation.
 */

/**
 * CPU time in microseconds. OSCPUVirtualTimeMicroseconds is the OS-measured
 * CPU time; user + system time fills in where the server leaves it at 0.
 */
export const CPU_TIME_US = `if(ProfileEvents['OSCPUVirtualTimeMicroseconds'] > 0,
      ProfileEvents['OSCPUVirtualTimeMicroseconds'],
      ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'])`;
