import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter } from "react-router-dom";

import DataTasksPage from "./DataTasksPage";
import userEvent from "@testing-library/user-event";

describe("DataTasksPage", () => {
  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("disables active pipelines but allows stale pipelines to retry", async () => {
    const recent = new Date().toISOString();
    const old = new Date(Date.now() - 2 * 60 * 60 * 1000).toISOString();
    const fetchMock = vi.fn<typeof fetch>(async () => new Response(JSON.stringify([
      { id: 10, status: "success", post_pipeline_phase: "starting", post_pipeline_started_at: recent },
      { id: 11, status: "success", post_pipeline_phase: "ai_running", post_pipeline_started_at: old, post_pipeline_activity_at: recent },
      { id: 12, status: "success", post_pipeline_phase: "ai_running", post_pipeline_started_at: old, post_pipeline_activity_at: old },
      ...["third_lens_done", "third_lens_failed", "third_lens_skipped"].map((phase, index) => ({
        id: 20 + index, status: "success", post_pipeline_phase: phase, post_pipeline_activity_at: recent,
      })),
    ]), { status: 200 }));
    vi.stubGlobal("fetch", fetchMock);
    render(<MemoryRouter><DataTasksPage /></MemoryRouter>);
    const busy = await screen.findAllByRole("button", { name: "后置任务执行中" });
    expect(busy).toHaveLength(5);
    for (const button of busy) {
      expect(button).toBeDisabled();
      await userEvent.click(button);
    }
    expect(screen.queryByText("运行后置流水线？")).not.toBeInTheDocument();
    expect(fetchMock.mock.calls.every(([, options]) => options?.method !== "POST")).toBe(true);
    const retry = screen.getByRole("button", { name: /^后置任务$/ });
    expect(retry).toBeEnabled();
    await userEvent.click(retry);
    expect(await screen.findByText("运行后置流水线？")).toBeInTheDocument();
  });

  it("renders worth-buy summary column", async () => {
    const fetchMock = vi.fn(async () => {
      return new Response(
        JSON.stringify([
          {
            id: 1,
            external_uuid: "u-1",
            status: "success",
            created_at: "2026-04-08T00:00:00Z",
            finished_at: "2026-04-08T00:10:00Z",
            universe_size: 100,
            snapshot_ok: 98,
            snapshot_failed: 2,
            provider_label: "tushare",
            investment_quality_summary: {
              worth_buy_count: 12,
              analyzed_count: 98,
              label_zh: "值得买入 12/98",
            },
          },
        ]),
        { status: 200 },
      );
    });
    vi.stubGlobal("fetch", fetchMock);

    render(
      <MemoryRouter>
        <DataTasksPage />
      </MemoryRouter>,
    );

    await waitFor(() => {
      expect(screen.getAllByText("是否值得买入").length).toBeGreaterThan(0);
      expect(screen.getByText("值得买入 12/98")).toBeInTheDocument();
    });
  });
});
