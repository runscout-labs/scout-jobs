import type { BackendClient } from "./backend-client.ts";
import type { Dispatcher } from "./dispatcher.ts";
import { log } from "./log.ts";

/** Until the first manifest arrives, ask this often. */
export const FIRST_LOAD_RETRY_MS = 30_000;
/** Then re-read it this often, so task and schedule changes need no redeploy. */
export const REFRESH_MS = 5 * 60_000;

/**
 * Keeps the dispatcher on the backend's current manifest. If the backend
 * can't be reached, the last manifest that loaded keeps working.
 */
export class ManifestLoader {
  private readonly backend: Pick<BackendClient, "getManifest">;
  private readonly dispatcher: Dispatcher;
  private readonly onFirstLoad: () => Promise<void> | void;
  private loaded = false;
  private timer: NodeJS.Timeout | null = null;
  private stopped = false;

  constructor(options: {
    backend: Pick<BackendClient, "getManifest">;
    dispatcher: Dispatcher;
    /** Runs once, after the first manifest is applied. */
    onFirstLoad?: () => Promise<void> | void;
  }) {
    this.backend = options.backend;
    this.dispatcher = options.dispatcher;
    this.onFirstLoad = options.onFirstLoad ?? (() => {});
  }

  /** Fetch and apply the manifest once. Returns false (and keeps the last one) on failure. */
  async load() {
    try {
      await this.dispatcher.applyManifest(await this.backend.getManifest());
    } catch (error) {
      log(this.loaded ? "warn" : "error", this.loaded
        ? "Could not refresh the backend manifest; keeping the last one"
        : "Could not load the backend manifest", { error });
      return false;
    }
    if (!this.loaded) {
      this.loaded = true;
      await this.onFirstLoad();
    }
    return true;
  }

  start(firstLoadRetryMs = FIRST_LOAD_RETRY_MS, refreshMs = REFRESH_MS) {
    const next = async () => {
      if (this.stopped) return;
      await this.load();
      if (!this.stopped) this.timer = setTimeout(next, this.loaded ? refreshMs : firstLoadRetryMs);
    };
    void next();
  }

  stop() {
    this.stopped = true;
    if (this.timer) clearTimeout(this.timer);
  }
}
