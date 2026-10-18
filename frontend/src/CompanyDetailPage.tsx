import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { Alert, Button, Card, Descriptions, Space, Spin, Table, Typography, message } from "antd";
import type { ColumnsType } from "antd/es/table";
import { AiAnalysisSections } from "./components/AiAnalysisSections";
import { DcfSnapshotCard } from "./components/DcfSnapshotCard";
import { InsuranceResearchCard, type InsuranceResearch } from "./components/InsuranceResearchCard";
import { BankResearchCard, type BankResearch } from "./components/BankResearchCard";

const IncomeComboChart = lazy(async () => {
  const m = await import("./IncomeComboChart");
  return { default: m.IncomeComboChart };
});

type LiveQuoteBlock = {
  ok: boolean;
  fetched_at: string;
  error: string | null;
  data: Record<string, unknown> | null;
};

type CompanyAiAnalysisMeta = {
  context_hash: string;
  prompt_version: string;
  model: string;
  generated_at: string;
  cached?: boolean;
  analysis_date?: string;
};

type CompanyAiAnalysisResponse = {
  summary: string;
  key_metrics_commentary: string;
  risks: string;
  alignment_with_scores: string;
  investment_quality_commentary?: string;
  narrative_markdown: string;
  ai_score: number;
  ai_score_rationale?: string;
  opportunity_score: number | null;
  opportunity_score_rationale?: string;
  dcf_snapshot?: CompanyDcfBlock | null;
  meta: CompanyAiAnalysisMeta;
};

type PersistedAiAnalysisBlock = {
  ts_code: string;
  analysis_date: string;
  run_id: number | null;
  ai_score: number;
  ai_score_rationale: string | null;
  opportunity_score?: number | null;
  opportunity_score_rationale?: string | null;
  summary: string;
  key_metrics_commentary: string;
  risks: string;
  alignment_with_scores: string;
  narrative_markdown: string;
  dcf_snapshot: CompanyDcfBlock | null;
  dcf_ok: boolean | null;
  dcf_headline: string | null;
  context_hash: string;
  prompt_version: string;
  model: string;
  generated_at: string | null;
};

type CompanyDcfBlock = {
  ok: boolean;
  skip_reason?: string | null;
  message?: string | null;
  warnings?: string[];
  notes?: string[];
  assumptions?: Record<string, unknown> | null;
  values?: Record<string, unknown> | null;
};

type CompanyDetailResponse = {
  run_id: number;
  ts_code: string;
  run: {
    id: number;
    status: string;
    created_at: string | null;
    finished_at: string | null;
  };
  run_snapshot: Record<string, unknown>;
  reference: Record<string, unknown> | null;
  financials: {
    income: Record<string, unknown>[];
    balance: Record<string, unknown>[];
    cashflow: Record<string, unknown>[];
  };
  live_quote: LiveQuoteBlock;
  insurance_research?: InsuranceResearch | null;
  bank_research?: BankResearch | null;
  research_guardrails?: { sector?: string };
  dcf?: CompanyDcfBlock | null;
  persisted_ai_analysis?: PersistedAiAnalysisBlock | null;
};

type DetailInvestmentQuality = {
  total_score: number | null;
  decision: string;
  decision_label_zh: string;
  is_undervalued: boolean | null;
  is_worth_buy?: boolean | null;
  worth_buy_label_zh?: string;
  worth_buy_reason_codes?: string[];
  module_scores: Record<string, number | null>;
  reasons: string[];
  risk_flags: Array<{ code: string; severity: number; message: string }>;
};

const EMPTY = "—";
const AI_PROMPT_VERSION = "v9-correctness";
const IQ_CACHE_PREFIX = "vs:detail:iq:v9-correctness:";
const AI_CACHE_PREFIX = "vs:detail:ai:v9-correctness:";
const DCF_CACHE_PREFIX = "vs:detail:dcf:v9-correctness:";

function buildIqCacheKey(runId: string, tsCode: string): string {
  return `${IQ_CACHE_PREFIX}${runId}:${tsCode}`;
}

function buildAiCacheKey(runId: string, tsCode: string): string {
  return `${AI_CACHE_PREFIX}${runId}:${tsCode}`;
}

function buildDcfCacheKey(runId: string, tsCode: string): string {
  return `${DCF_CACHE_PREFIX}${runId}:${tsCode}`;
}

function fmtNum(v: unknown): string {
  if (v === null || v === undefined) {
    return EMPTY;
  }
  if (typeof v === "number" && !Number.isNaN(v)) {
    return Number.isInteger(v) ? String(v) : v.toFixed(4);
  }
  return String(v);
}

export default function CompanyDetailPage() {
  const { runId, tsCode } = useParams<{ runId: string; tsCode: string }>();
  const navigate = useNavigate();
  const [loading, setLoading] = useState(true);
  const [detail, setDetail] = useState<CompanyDetailResponse | null>(null);
  const [aiLoading, setAiLoading] = useState(false);
  const [aiError, setAiError] = useState<string | null>(null);
  const [aiResult, setAiResult] = useState<CompanyAiAnalysisResponse | null>(null);
  const [iqLoading, setIqLoading] = useState(false);
  const [iqError, setIqError] = useState<string | null>(null);
  const [iqResult, setIqResult] = useState<DetailInvestmentQuality | null>(null);
  const [dcfLoading, setDcfLoading] = useState(false);
  const [dcfResult, setDcfResult] = useState<CompanyDcfBlock | null>(null);

  useEffect(() => {
    if (!runId || !tsCode) {
      return;
    }
    const rid = Number(runId);
    if (!Number.isFinite(rid)) {
      message.error("无效的 run id");
      return;
    }
    const code = decodeURIComponent(tsCode);
    let cancelled = false;
    setLoading(true);
    void (async () => {
      try {
        const q = new URLSearchParams({ include_persisted_ai: "true" });
        const res = await fetch(
          `/api/v1/runs/${rid}/companies/${encodeURIComponent(code)}/detail?${q.toString()}`,
        );
        if (res.status === 404) {
          const t = await res.text();
          message.error(t || "未找到");
          if (!cancelled) {
            setDetail(null);
          }
          return;
        }
        if (!res.ok) {
          throw new Error(await res.text());
        }
        const body = (await res.json()) as CompanyDetailResponse;
        if (!cancelled) {
          setDetail(body);
        }
      } catch (e) {
        message.error(`加载详情失败：${e}`);
        if (!cancelled) {
          setDetail(null);
        }
      } finally {
        if (!cancelled) {
          setLoading(false);
        }
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [runId, tsCode]);

  useEffect(() => {
    if (!runId || !tsCode) {
      setIqResult(null);
      setAiResult(null);
      setDcfResult(null);
      return;
    }
    const code = decodeURIComponent(tsCode);
    try {
      const iqRaw = window.localStorage.getItem(buildIqCacheKey(runId, code));
      if (iqRaw) {
        const iqParsed = JSON.parse(iqRaw) as { investment_quality?: DetailInvestmentQuality };
        if (iqParsed && iqParsed.investment_quality) {
          setIqResult(iqParsed.investment_quality);
        }
      }
      const aiRaw = window.localStorage.getItem(buildAiCacheKey(runId, code));
      if (aiRaw) {
        const aiParsed = JSON.parse(aiRaw) as { ai_result?: CompanyAiAnalysisResponse };
        if (aiParsed?.ai_result?.meta?.prompt_version === AI_PROMPT_VERSION) {
          setAiResult(aiParsed.ai_result);
        }
      }
      const dcfRaw = window.localStorage.getItem(buildDcfCacheKey(runId, code));
      if (dcfRaw) {
        const dcfParsed = JSON.parse(dcfRaw) as { dcf_result?: CompanyDcfBlock | null };
        if (dcfParsed && "dcf_result" in dcfParsed) {
          setDcfResult(dcfParsed.dcf_result ?? null);
        }
      }
    } catch {
      // ignore broken cache
    }
  }, [runId, tsCode]);

  const displayAi = useMemo(() => {
    if (aiResult) {
      return {
        kind: "fresh" as const,
        data: {
          summary: aiResult.summary,
          key_metrics_commentary: aiResult.key_metrics_commentary,
          risks: aiResult.risks,
          alignment_with_scores: aiResult.alignment_with_scores,
          investment_quality_commentary: aiResult.investment_quality_commentary,
          narrative_markdown: aiResult.narrative_markdown,
          ai_score: aiResult.ai_score,
          ai_score_rationale: aiResult.ai_score_rationale,
          opportunity_score: aiResult.opportunity_score,
          opportunity_score_rationale: aiResult.opportunity_score_rationale,
          meta: aiResult.meta,
        },
        dcf: aiResult.dcf_snapshot ?? null,
      };
    }
    const p = detail?.persisted_ai_analysis;
    if (p && p.prompt_version === AI_PROMPT_VERSION) {
      return {
        kind: "persisted" as const,
        data: {
          summary: p.summary,
          key_metrics_commentary: p.key_metrics_commentary,
          risks: p.risks,
          alignment_with_scores: p.alignment_with_scores,
          narrative_markdown: p.narrative_markdown,
          ai_score: p.ai_score,
          ai_score_rationale: p.ai_score_rationale ?? undefined,
          opportunity_score: p.opportunity_score,
          opportunity_score_rationale: p.opportunity_score_rationale ?? undefined,
          meta: {
            analysis_date: p.analysis_date,
            context_hash: p.context_hash,
            prompt_version: p.prompt_version,
            model: p.model,
            generated_at: p.generated_at ?? undefined,
          },
        },
        dcf: p.dcf_snapshot,
      };
    }
    return null;
  }, [aiResult, detail?.persisted_ai_analysis]);

  const loadDcfValuation = async () => {
    if (!runId || !tsCode) {
      return;
    }
    const rid = Number(runId);
    if (!Number.isFinite(rid)) {
      message.error("无效的 run id");
      return;
    }
    const code = decodeURIComponent(tsCode);
    setDcfLoading(true);
    try {
      const params = new URLSearchParams({ include_dcf: "1", t: String(Date.now()) });
      const res = await fetch(
        `/api/v1/runs/${rid}/companies/${encodeURIComponent(code)}/detail?${params.toString()}`,
      );
      if (!res.ok) {
        throw new Error(await res.text());
      }
      const body = (await res.json()) as CompanyDetailResponse;
      const nextDcf = body.dcf ?? null;
      setDetail((prev) => (prev ? { ...prev, dcf: nextDcf } : prev));
      setDcfResult(nextDcf);
      if (runId) {
        try {
          window.localStorage.setItem(
            buildDcfCacheKey(runId, code),
            JSON.stringify({ cached_at: new Date().toISOString(), dcf_result: nextDcf }),
          );
        } catch {
          // ignore quota/storage errors
        }
      }
    } catch (e) {
      message.error(`加载 DCF 失败：${e}`);
    } finally {
      setDcfLoading(false);
    }
  };

  const runAiAnalysis = async () => {
    if (!runId || !tsCode) {
      return;
    }
    const rid = Number(runId);
    if (!Number.isFinite(rid)) {
      message.error("无效的 run id");
      return;
    }
    const code = decodeURIComponent(tsCode);
    setAiLoading(true);
    setAiError(null);
    try {
      const res = await fetch(
        `/api/v1/runs/${rid}/companies/${encodeURIComponent(code)}/ai-analysis?force_refresh=1&t=${Date.now()}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: "{}",
        },
      );
      if (res.status === 404) {
        const t = await res.json().catch(() => ({}));
        const d = (t as { detail?: string }).detail;
        setAiError(typeof d === "string" ? d : "未找到");
        return;
      }
      if (res.status === 503) {
        const t = await res.json().catch(() => ({}));
        const d = (t as { detail?: string }).detail;
        setAiError(typeof d === "string" ? d : "AI 功能未启用或未配置");
        return;
      }
      if (res.status === 502) {
        const t = await res.json().catch(() => ({}));
        const d = (t as { detail?: string }).detail;
        setAiError(typeof d === "string" ? d : "上游模型调用失败");
        return;
      }
      if (res.status === 504) {
        const t = await res.json().catch(() => ({}));
        const d = (t as { detail?: string }).detail;
        setAiError(typeof d === "string" ? d : "模型响应超时，请稍后重试或调大服务端超时配置");
        return;
      }
      if (!res.ok) {
        const txt = await res.text();
        throw new Error(txt || `HTTP ${res.status}`);
      }
      const body = (await res.json()) as CompanyAiAnalysisResponse;
      setAiResult(body);
      if (runId) {
        try {
          window.localStorage.setItem(
            buildAiCacheKey(runId, code),
            JSON.stringify({ cached_at: new Date().toISOString(), ai_result: body }),
          );
        } catch {
          // ignore quota/storage errors
        }
      }
    } catch (e) {
      setAiError(`请求失败：${e}`);
    } finally {
      setAiLoading(false);
    }
  };

  const runInvestmentQuality = async () => {
    if (!runId || !tsCode) {
      return;
    }
    const rid = Number(runId);
    if (!Number.isFinite(rid)) {
      message.error("无效的 run id");
      return;
    }
    const code = decodeURIComponent(tsCode);
    setIqLoading(true);
    setIqError(null);
    try {
      const res = await fetch(
        `/api/v1/runs/${rid}/companies/${encodeURIComponent(code)}/investment-quality?t=${Date.now()}`,
        {
        method: "POST",
        },
      );
      if (!res.ok) {
        throw new Error(await res.text());
      }
      const body = (await res.json()) as { investment_quality?: DetailInvestmentQuality };
      if (!body.investment_quality) {
        throw new Error("投资质量结果缺失");
      }
      setIqResult(body.investment_quality);
      if (runId) {
        const cacheKey = buildIqCacheKey(runId, code);
        try {
          window.localStorage.setItem(
            cacheKey,
            JSON.stringify({
              cached_at: new Date().toISOString(),
              investment_quality: body.investment_quality,
            }),
          );
        } catch {
          // ignore quota/storage errors
        }
      }
    } catch (e) {
      setIqError(`请求失败：${e}`);
    } finally {
      setIqLoading(false);
    }
  };

  const snap = detail?.run_snapshot;
  const financialSector = detail?.research_guardrails?.sector === "financial" || Boolean(detail?.bank_research || detail?.insurance_research);
  const displayDcf = dcfResult ?? detail?.dcf ?? null;
  const incomeCols: ColumnsType<Record<string, unknown>> = [
    { title: "报告期", dataIndex: "end_date", width: 100 },
    { title: "营收", dataIndex: "total_revenue", align: "right", render: fmtNum },
    { title: "归母净利", dataIndex: "n_income_attr_p", align: "right", render: fmtNum },
    { title: "基本 EPS", dataIndex: "basic_eps", align: "right", render: fmtNum },
  ];
  const balanceCols: ColumnsType<Record<string, unknown>> = [
    { title: "报告期", dataIndex: "end_date", width: 100 },
    { title: "总资产", dataIndex: "total_assets", align: "right", render: fmtNum },
    { title: "总负债", dataIndex: "total_liab", align: "right", render: fmtNum },
    { title: "股东权益", dataIndex: "total_hldr_eqy_exc_min_int", align: "right", render: fmtNum },
  ];
  const cashCols: ColumnsType<Record<string, unknown>> = [
    { title: "报告期", dataIndex: "end_date", width: 100 },
    { title: "经营现金流", dataIndex: "n_cashflow_act", align: "right", render: fmtNum },
    { title: "投资现金流", dataIndex: "n_cash_flows_inv_act", align: "right", render: fmtNum },
    { title: "筹资现金流", dataIndex: "n_cash_flows_fnc_act", align: "right", render: fmtNum },
  ];

  return (
    <div>
      <Space style={{ marginBottom: 16 }}>
        <Button type="link" onClick={() => navigate(-1)} style={{ padding: 0 }}>
          ← 返回列表
        </Button>
      </Space>
      <Typography.Title level={3} className="vs-page-heading">
        公司详情 {detail?.ts_code ? `· ${detail.ts_code}` : ""}
      </Typography.Title>
      <Typography.Paragraph type="secondary" className="vs-page-lead">
        本页聚合该次 Run 的冻结筛分快照、行情与财报摘要；AI 与 DCF 需手动触发。
      </Typography.Paragraph>

      <InsuranceResearchCard data={detail?.insurance_research} />
      <BankResearchCard data={detail?.bank_research} />
      {detail?.persisted_ai_analysis && detail.persisted_ai_analysis.prompt_version !== AI_PROMPT_VERSION && <Alert type="info" message="已有分析使用旧数据与策略口径，请重新生成。历史记录仍可查看。" />}
      <Card className="vs-surface-card" loading={loading} style={{ marginBottom: 16 }}>
        {!detail ? null : (
          <>
            <Typography.Title level={5}>筛选快照（Run #{detail.run.id}）</Typography.Title>
            <Typography.Paragraph type="secondary" style={{ marginBottom: 12 }}>
              以下分数与 provenance 均来自该次批跑结果，完成时间：{detail.run.finished_at ?? detail.run.created_at ?? EMPTY}
              ；与下方「行情」拉取时刻无关。
            </Typography.Paragraph>
            <Descriptions bordered size="small" column={2}>
              <Descriptions.Item label="代码">{String(snap?.symbol ?? EMPTY)}</Descriptions.Item>
              <Descriptions.Item label="名称">{String(snap?.display_name ?? EMPTY)}</Descriptions.Item>
              <Descriptions.Item label="巴菲特分">{financialSector ? "不适用" : fmtNum(snap?.buffett_score)}</Descriptions.Item>
              <Descriptions.Item label="格雷厄姆分">{financialSector ? "不适用" : fmtNum(snap?.graham_score)}</Descriptions.Item>
              <Descriptions.Item label="综合分（双维）">{financialSector ? "不参与排名" : fmtNum(snap?.combined_score)}</Descriptions.Item>
              <Descriptions.Item label="第三套分">{financialSector ? "不适用" : fmtNum(snap?.third_lens_score)}</Descriptions.Item>
              <Descriptions.Item label="三元综合">{financialSector ? "不参与排名" : fmtNum(snap?.final_triple_score)}</Descriptions.Item>
              <Descriptions.Item label="数据覆盖">{financialSector ? "需行业专用评价" : snap?.coverage_ok === false ? "不足" : "足"}</Descriptions.Item>
              <Descriptions.Item label="数据时间" span={2}>
                {[
                  snap?.trade_cal_date ? `市值日 ${String(snap.trade_cal_date)}` : "",
                  snap?.financials_end_date ? `财报期 ${String(snap.financials_end_date)}` : "",
                  snap?.data_source ? `源 ${String(snap.data_source)}` : "",
                ]
                  .filter(Boolean)
                  .join("；") || EMPTY}
              </Descriptions.Item>
              <Descriptions.Item label="分数解释" span={2}>
                {financialSector ? "原 Run 的通用分数保留为历史记录；当前金融行业不使用这些分数判断买入或参与综合排名。" : String(snap?.score_explanation_zh ?? EMPTY)}
              </Descriptions.Item>
            </Descriptions>

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              价值质量判断（手动触发）
            </Typography.Title>
            <Space wrap style={{ marginBottom: 12 }}>
              <Button loading={iqLoading} onClick={() => void runInvestmentQuality()}>
                立即评估
              </Button>
            </Space>
            {iqError ? (
              <Typography.Paragraph type="danger" style={{ marginBottom: 12 }}>
                {iqError}
              </Typography.Paragraph>
            ) : null}
            {iqResult ? (
              <>
                <Descriptions bordered size="small" column={2}>
                  <Descriptions.Item label="结论">{iqResult.decision_label_zh}</Descriptions.Item>
                  <Descriptions.Item label="是否低估">{iqResult.is_undervalued == null ? "无法判断" : iqResult.is_undervalued ? "是" : "否"}</Descriptions.Item>
                  <Descriptions.Item label="是否值得买入">
                    {iqResult.worth_buy_label_zh ?? (iqResult.is_worth_buy == null ? "无法判断" : iqResult.is_worth_buy ? "值得买入" : "谨慎观察")}
                  </Descriptions.Item>
                  <Descriptions.Item label="总分">{fmtNum(iqResult.total_score)}</Descriptions.Item>
                  <Descriptions.Item label="判定依据码" span={2}>
                    {iqResult.worth_buy_reason_codes?.join("；") || EMPTY}
                  </Descriptions.Item>
                  <Descriptions.Item label="模块分" span={2}>
                    {Object.entries(iqResult.module_scores)
                      .map(([k, v]) => `${k}: ${fmtNum(v)}`)
                      .join("；") || EMPTY}
                  </Descriptions.Item>
                  <Descriptions.Item label="原因" span={2}>
                    {iqResult.reasons.join("；") || EMPTY}
                  </Descriptions.Item>
                  <Descriptions.Item label="风险提示" span={2}>
                    {iqResult.risk_flags.length > 0
                      ? iqResult.risk_flags.map((x) => x.message).join("；")
                      : EMPTY}
                  </Descriptions.Item>
                </Descriptions>
              </>
            ) : null}

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              AI 分析（手动触发）
            </Typography.Title>
            <Alert
              type="warning"
              showIcon
              style={{ marginBottom: 12 }}
              message="免责声明"
              description="以下由大模型根据本页已展示的结构化数据生成，仅供信息参考，不构成投资建议。模型可能遗漏或误解信息，请勿作为唯一决策依据。"
            />
            <Space wrap style={{ marginBottom: 12 }}>
              <Button type="primary" loading={aiLoading} onClick={() => void runAiAnalysis()}>
                生成 AI 分析
              </Button>
              {aiResult?.meta?.cached ? (
                <Typography.Text type="secondary">本次结果来自缓存</Typography.Text>
              ) : null}
            </Space>
            {aiError ? (
              <Typography.Paragraph type="danger" style={{ marginBottom: 12 }}>
                {aiError}
              </Typography.Paragraph>
            ) : null}
            {displayAi?.kind === "persisted" ? (
              <Alert
                type="info"
                showIcon
                style={{ marginBottom: 16 }}
                message="已展示最新落库分析"
                description="以下为数据库中该代码最近一次成功落库的结构化结果（含分析时点 DCF 快照）。点击「生成 AI 分析」可刷新当日记录。"
              />
            ) : null}
            {displayAi ? (
              <div style={{ marginBottom: 8 }}>
                <AiAnalysisSections
                  data={displayAi.data}
                  dcfExtra={<DcfSnapshotCard dcf={displayAi.dcf} />}
                />
              </div>
            ) : null}

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              简化 DCF 估值（手动触发）
            </Typography.Title>
            <Alert
              type="warning"
              showIcon
              style={{ marginBottom: 12 }}
              message="免责声明"
              description="以下为基于财报摘要与固定假设的机械化折现估算，投资活动现金流仅作资本开支粗代理；结果高度依赖参数与数据质量，仅供学习参考，不构成投资建议。"
            />
            <Space wrap style={{ marginBottom: 12 }}>
              <Button loading={dcfLoading} onClick={() => void loadDcfValuation()}>
                加载 DCF 估值
              </Button>
            </Space>
            {displayDcf ? (
              displayDcf.ok && displayDcf.values && displayDcf.assumptions ? (
                <div style={{ marginBottom: 16 }}>
                  <Descriptions bordered size="small" column={2} title="假设与结果摘要">
                    <Descriptions.Item label="WACC">
                      {fmtNum(displayDcf.assumptions.wacc)}
                    </Descriptions.Item>
                    <Descriptions.Item label="预测期增长率 g">
                      {fmtNum(displayDcf.assumptions.stage1_growth)}
                    </Descriptions.Item>
                    <Descriptions.Item label="永续增长率 g_terminal">
                      {fmtNum(displayDcf.assumptions.terminal_growth)}
                    </Descriptions.Item>
                    <Descriptions.Item label="预测年数">
                      {String(displayDcf.assumptions.forecast_years ?? EMPTY)}
                    </Descriptions.Item>
                    <Descriptions.Item label="基期折现基数（代理）" span={2}>
                      {fmtNum(displayDcf.assumptions.base_fcf)}
                    </Descriptions.Item>
                    {displayDcf.assumptions.financial_reported_n_income != null &&
                    displayDcf.assumptions.financial_reported_n_income !== undefined ? (
                      <>
                        <Descriptions.Item label="年报归母净利（折现前）" span={2}>
                          {fmtNum(displayDcf.assumptions.financial_reported_n_income)}
                        </Descriptions.Item>
                        <Descriptions.Item label="金融业折现基数系数" span={2}>
                          {fmtNum(displayDcf.assumptions.financial_ni_base_scale)}
                        </Descriptions.Item>
                      </>
                    ) : null}
                    <Descriptions.Item label="每股内在价值（元）" span={2}>
                      {fmtNum(displayDcf.values.value_per_share)}
                    </Descriptions.Item>
                    <Descriptions.Item label="企业价值 EV" span={2}>
                      {fmtNum(displayDcf.values.enterprise_value)}
                    </Descriptions.Item>
                    {displayDcf.assumptions.financial_equity_direct_bridge === true ? (
                      <Descriptions.Item label="表内有息净负债（参考，未参与扣减）" span={2}>
                        {fmtNum(displayDcf.assumptions.balance_sheet_net_debt_proxy)}
                      </Descriptions.Item>
                    ) : null}
                  </Descriptions>
                  {(() => {
                    const closeRaw = detail.live_quote.ok
                      ? detail.live_quote.data?.close
                      : undefined;
                    const close =
                      typeof closeRaw === "number"
                        ? closeRaw
                        : typeof closeRaw === "string"
                          ? Number(closeRaw)
                          : NaN;
                    const intrinsic = Number(displayDcf.values?.value_per_share);
                    if (
                      !Number.isFinite(close) ||
                      close <= 0 ||
                      !Number.isFinite(intrinsic) ||
                      intrinsic <= 0
                    ) {
                      return null;
                    }
                    const pct = ((intrinsic - close) / close) * 100;
                    return (
                      <Typography.Paragraph style={{ marginTop: 8 }}>
                        相对最新收盘价（{fmtNum(close)}）：内在价值偏离约{" "}
                        <Typography.Text strong>{pct.toFixed(2)}%</Typography.Text>
                        （正值表示估算高于现价，负值表示低于现价）
                      </Typography.Paragraph>
                    );
                  })()}
                  {displayDcf.warnings && displayDcf.warnings.length > 0 ? (
                    <Typography.Paragraph type="secondary" style={{ marginTop: 8 }}>
                      提示：{displayDcf.warnings.join("；")}
                    </Typography.Paragraph>
                  ) : null}
                </div>
              ) : (
                <Typography.Paragraph type="secondary">
                  未能完成估值
                  {displayDcf.skip_reason ? `（${displayDcf.skip_reason}）` : ""}
                  {displayDcf.message ? `：${displayDcf.message}` : ""}
                </Typography.Paragraph>
              )
            ) : null}

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              行情（TuShare daily，独立拉取）
            </Typography.Title>
            <Typography.Paragraph type="secondary">
              刷新时间：{detail.live_quote.fetched_at}
              {!detail.live_quote.ok && detail.live_quote.error
                ? ` · 失败：${detail.live_quote.error}`
                : ""}
            </Typography.Paragraph>
            {detail.live_quote.ok && detail.live_quote.data ? (
              <Descriptions bordered size="small" column={2}>
                {Object.entries(detail.live_quote.data).map(([k, v]) => (
                  <Descriptions.Item key={k} label={k}>
                    {fmtNum(v)}
                  </Descriptions.Item>
                ))}
              </Descriptions>
            ) : (
              <Typography.Text type="secondary">暂无行情数据</Typography.Text>
            )}

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              公司主数据（security_reference）
            </Typography.Title>
            {!detail.reference || Object.keys(detail.reference).length === 0 ? (
              <Typography.Text type="secondary">无参考表数据，可执行 sync-reference</Typography.Text>
            ) : (
              <Descriptions bordered size="small" column={2}>
                {Object.entries(detail.reference).map(([k, v]) => (
                  <Descriptions.Item key={k} label={k}>
                    {v === null || v === undefined ? EMPTY : String(v)}
                  </Descriptions.Item>
                ))}
              </Descriptions>
            )}

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              利润表（摘要）
            </Typography.Title>
            <Suspense
              fallback={
                <div style={{ marginBottom: 16 }}>
                  <Spin size="small" /> <Typography.Text type="secondary"> 加载图表…</Typography.Text>
                </div>
              }
            >
              <IncomeComboChart income={detail.financials.income} />
            </Suspense>
            <Table
              className="vs-data-table"
              bordered={false}
              size="small"
              rowKey={(_, i) => `inc-${i}`}
              columns={incomeCols}
              dataSource={detail.financials.income}
              pagination={false}
              locale={{ emptyText: "暂无数据（可执行 sync-financial-statements）" }}
            />

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              资产负债表（摘要）
            </Typography.Title>
            <Table
              className="vs-data-table"
              bordered={false}
              size="small"
              rowKey={(_, i) => `bal-${i}`}
              columns={balanceCols}
              dataSource={detail.financials.balance}
              pagination={false}
              locale={{ emptyText: "暂无数据" }}
            />

            <Typography.Title level={5} style={{ marginTop: 24 }}>
              现金流量表（摘要）
            </Typography.Title>
            <Table
              className="vs-data-table"
              bordered={false}
              size="small"
              rowKey={(_, i) => `cf-${i}`}
              columns={cashCols}
              dataSource={detail.financials.cashflow}
              pagination={false}
              locale={{ emptyText: "暂无数据" }}
            />
          </>
        )}
      </Card>
    </div>
  );
}
