import { interrupted, SkyError, type Intent, type SkyPilotClient } from "./client.js";

type Pending = Intent & {
  signal: AbortSignal;
  finish(error?: SkyError): void;
};

// A provision intent already belongs to the Gateway. It supplies cancellation
// and replays the same operation ID after recovery. Do not create a second
// worker, enrollment grant, or SkyPilot lease while waiting for capacity.
export class AdmissionQueue {
  private pending = new Map<string, Pending>();
  private timer?: NodeJS.Timeout;
  private checking = false;
  private changed = false;
  private cursor = 0;

  constructor(private client: SkyPilotClient, private warn?: (message: string) => void) {}

  wait(intent: Intent, signal: AbortSignal, afterRace: boolean) {
    const { id } = intent;
    if (this.pending.has(id)) throw new SkyError("busy", id);
    if (signal.aborted) throw interrupted(id, signal);
    return new Promise<void>((resolve, reject) => {
      const cancel = () => finish(interrupted(id, signal));
      const finish = (error?: SkyError) => {
        signal.removeEventListener("abort", cancel);
        this.pending.delete(id);
        if (this.pending.size === 0) clearTimeout(this.timer);
        if (error) reject(error);
        else resolve();
      };
      this.pending.set(id, { ...intent, signal, finish });
      signal.addEventListener("abort", cancel, { once: true });
      if (!afterRace) this.wake();
      else if (!this.checking && (!this.timer || this.pending.size === 1)) this.schedule();
    });
  }

  wake() {
    if (!this.pending.size || this.changed) return;
    this.changed = true;
    clearTimeout(this.timer);
    if (!this.checking) queueMicrotask(() => void this.check());
  }

  private schedule() {
    clearTimeout(this.timer);
    // The administrator's reporters refresh every 20 seconds. Reclaim
    // and new submissions also wake this queue immediately.
    this.timer = setTimeout(() => this.wake(), 20_000);
  }

  private async check() {
    this.checking = true;
    this.changed = false;
    const waiting = [...this.pending.values()];
    // The restricted stdio transport admits at most 128 KiB per request.
    // Page large queues without turning a packet bound into a worker cap.
    if (this.cursor >= waiting.length) this.cursor = 0;
    const batch = waiting.slice(this.cursor, this.cursor + 768);
    this.cursor = this.cursor + batch.length < waiting.length ? this.cursor + batch.length : 0;
    const current = (item: Pending) => this.pending.get(item.id) === item && !item.signal.aborted;
    try {
      if (!batch.length) return;
      const plan = await this.client.plan!(batch, AbortSignal.timeout(55_000));
      const ranked = batch.map((item, i) => ({ item, choice: plan[i]! }))
        .sort((a, b) => (a.choice.rank ?? 0) - (b.choice.rank ?? 0));
      for (const { item, choice } of ranked) {
        if (!current(item)) continue;
        if (choice.replay || choice.site) item.finish();
        else if (!choice.possible) item.finish(new SkyError("oversized", item.id, "preflight", true));
      }
    } catch (error) {
      if (error instanceof SkyError && error.code === "invalid_config") {
        for (const item of batch) {
          if (current(item)) item.finish(new SkyError("invalid_config", item.id, "preflight", true));
        }
      } else {
        this.warn?.("SkyPilot capacity check unavailable. Keeping pending requests queued.");
      }
    } finally {
      this.checking = false;
      if (this.changed) queueMicrotask(() => void this.check());
      else if (this.pending.size) this.schedule();
    }
  }
}
