/**
 * The backend's list of tasks and their settings. scout-jobs holds no task
 * knowledge of its own: everything it knows about a task comes from here.
 * Later tickets add schedules, retry rules and limits to each task.
 */
export type TaskSettings = {
  name: string;
};

export type Manifest = {
  tasks: TaskSettings[];
};

export class ManifestError extends Error {}

const TASK_NAME = /^[a-z0-9][a-z0-9-]{0,63}$/;

export function parseManifest(value: unknown): Manifest {
  if (!value || typeof value !== "object" || !Array.isArray((value as { tasks?: unknown }).tasks))
    throw new ManifestError("Manifest must be an object with a tasks list");
  const names = new Set<string>();
  const tasks = (value as { tasks: unknown[] }).tasks.map((task, index) => {
    const name = (task as { name?: unknown } | null)?.name;
    if (typeof name !== "string" || !TASK_NAME.test(name))
      throw new ManifestError(`Task ${index} has an invalid name`);
    if (names.has(name)) throw new ManifestError(`Task ${name} is listed twice`);
    names.add(name);
    return { name };
  });
  return { tasks };
}
