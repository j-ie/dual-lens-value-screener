import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";
import CompanyDetailPage from "./CompanyDetailPage";

afterEach(() => { cleanup(); vi.unstubAllGlobals(); window.localStorage.clear(); });
it("renders insurance evidence and does not reuse pre-insurance AI cache", async () => {
  window.localStorage.setItem("vs:detail:ai:1:601318.SH", JSON.stringify({ ai_result: { summary: "过时买入结论" } }));
  window.localStorage.setItem("vs:detail:iq:1:601318.SH", JSON.stringify({ investment_quality: { decision_label_zh: "可以买", module_scores: {}, reasons: [], risk_flags: [] } }));
  vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ run: { id: 1, status: "success" }, run_snapshot: { symbol: "601318.SH", display_name: "中国平安" }, reference: { industry: "保险" }, financials: { income: [], balance: [], cashflow: [] }, live_quote: { ok: false, data: null }, insurance_research: { status: "missing", message: "尚未收录保险数据" } }))));
  render(<MemoryRouter initialEntries={["/runs/1/companies/601318.SH"]}><Routes><Route path="/runs/:runId/companies/:tsCode" element={<CompanyDetailPage />} /></Routes></MemoryRouter>);
  expect(await screen.findByText("尚未收录保险数据")).toBeInTheDocument();
  expect(screen.queryByText("过时买入结论")).not.toBeInTheDocument();
  expect(screen.queryByText("可以买")).not.toBeInTheDocument();
});
it("shows unknown bank decisions after assessment and keeps them on reload", async () => {
  const iq = { total_score: null, decision: "not_applicable", decision_label_zh: "金融行业需专用研究", is_undervalued: null, is_worth_buy: null, worth_buy_label_zh: "无法判断", module_scores: { growth: null }, reasons: ["缺少银行压力情景"], risk_flags: [] };
  const detail = { run: { id: 2, status: "success" }, run_snapshot: { symbol: "600036.SH", display_name: "招商银行", combined_score: 99 }, research_guardrails: { sector: "financial" }, financials: { income: [], balance: [], cashflow: [] }, live_quote: { ok: false, data: null } };
  vi.stubGlobal("fetch", vi.fn(async (_url, init) => new Response(JSON.stringify(init?.method === "POST" ? { investment_quality: iq } : detail))));
  const page = () => <MemoryRouter initialEntries={["/runs/2/companies/600036.SH"]}><Routes><Route path="/runs/:runId/companies/:tsCode" element={<CompanyDetailPage />} /></Routes></MemoryRouter>;
  const first = render(page());
  fireEvent.click(await screen.findByRole("button", { name: "立即评估" }));
  expect(await screen.findByText("金融行业需专用研究")).toBeInTheDocument();
  expect(screen.getAllByText("无法判断")).toHaveLength(2);
  expect(screen.getAllByText("不参与排名")).toHaveLength(2);
  expect(screen.queryByText("99.00")).not.toBeInTheDocument();
  first.unmount();
  render(page());
  expect(await screen.findByText("金融行业需专用研究")).toBeInTheDocument();
});
it("rejects old industrial AI and DCF caches too", async () => {
  window.localStorage.setItem("vs:detail:dcf:3:000001.SZ", JSON.stringify({ dcf_result: { ok: true, message: "过期估值" } }));
  window.localStorage.setItem("vs:detail:ai:v8-bank:3:000001.SZ", JSON.stringify({ ai_result: { summary: "旧缓存分析", meta: { prompt_version: "v8-bank" } } }));
  vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ run: { id: 3, status: "success" }, run_snapshot: {}, financials: { income: [], balance: [], cashflow: [] }, live_quote: { ok: false, data: null }, persisted_ai_analysis: { summary: "旧数据库分析", prompt_version: "v8-bank" } }))));
  render(<MemoryRouter initialEntries={["/runs/3/companies/000001.SZ"]}><Routes><Route path="/runs/:runId/companies/:tsCode" element={<CompanyDetailPage />} /></Routes></MemoryRouter>);
  expect(await screen.findByText(/已有分析使用旧数据与策略口径/)).toBeInTheDocument();
  expect(screen.queryByText("旧数据库分析")).not.toBeInTheDocument();
  expect(screen.queryByText("旧缓存分析")).not.toBeInTheDocument();
  expect(screen.queryByText("过期估值")).not.toBeInTheDocument();
});
it.each(["local", "persisted"])("restores current AI from %s", async (source) => {
  const ai = { summary: "本轮正确口径分析", key_metrics_commentary: "指标说明", risks: "风险说明", alignment_with_scores: "策略说明", narrative_markdown: "", ai_score: 60, opportunity_score: null, meta: { prompt_version: "v9-correctness", model: "test", context_hash: "hash" } };
  if (source === "local") window.localStorage.setItem("vs:detail:ai:v9-correctness:2:600036.SH", JSON.stringify({ ai_result: ai }));
  vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ run: { id: 2, status: "success" }, run_snapshot: {}, financials: { income: [], balance: [], cashflow: [] }, live_quote: { ok: false, data: null }, persisted_ai_analysis: source === "persisted" ? { ...ai, ...ai.meta } : null }))));
  render(<MemoryRouter initialEntries={["/runs/2/companies/600036.SH"]}><Routes><Route path="/runs/:runId/companies/:tsCode" element={<CompanyDetailPage />} /></Routes></MemoryRouter>);
  expect(await screen.findByText("本轮正确口径分析")).toBeInTheDocument();
});
it("marks old persisted bank analysis stale and hides generic buy judgement", async () => {
  window.localStorage.setItem("vs:detail:ai:v7-insurance:2:600036.SH", JSON.stringify({ ai_result: { summary: "过时银行结论" } }));
  window.localStorage.setItem("vs:detail:iq:2:600036.SH", JSON.stringify({ investment_quality: { decision_label_zh: "可以买", module_scores: {}, reasons: [], risk_flags: [] } }));
  vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ run: { id: 2, status: "success" }, run_snapshot: { symbol: "600036.SH", display_name: "招商银行" }, reference: { industry: "银行" }, financials: { income: [], balance: [], cashflow: [] }, live_quote: { ok: false, data: null }, bank_research: { status: "missing", message: "待补银行公告" }, persisted_ai_analysis: { summary: "过时数据库结论", prompt_version: "v7-insurance" } }))));
  render(<MemoryRouter initialEntries={["/runs/2/companies/600036.SH"]}><Routes><Route path="/runs/:runId/companies/:tsCode" element={<CompanyDetailPage />} /></Routes></MemoryRouter>);
  expect(await screen.findByText(/已有分析使用旧数据与策略口径/)).toBeInTheDocument();
  expect(screen.queryByText("过时银行结论")).not.toBeInTheDocument();
  expect(screen.queryByText("过时数据库结论")).not.toBeInTheDocument();
  expect(screen.queryByText("可以买")).not.toBeInTheDocument();
});
