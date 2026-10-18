import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, expect, it } from "vitest";
import { InsuranceResearchCard, type InsuranceResearch } from "./InsuranceResearchCard";

afterEach(cleanup);
it("does not show insurance research for other industries", () => {
  const { container } = render(<InsuranceResearchCard />);
  expect(container).toBeEmptyDOMElement();
});
it("shows missing and unavailable evidence explicitly", () => {
  render(<InsuranceResearchCard data={{ status: "missing", message: "尚未收录" }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("尚未收录");
});
it("shows dated values, scope, units, source pages and limitations", () => {
  const data: InsuranceResearch = { status: "available", report_date: "2026-06-30", reviewed_at: "2026-10-18",
    source_url: "https://example.com/report.pdf", source_title: "官方公告",
    metrics: [{ key: "margin", label: "新业务价值率", value: "29.0", unit: "%", scope: "寿险及健康险", basis: "分母ANP", page: 49 }],
    price_to_ev: { value: "0.5992", quote_date: "20261016", ev_date: "2026-06-30", basis: "非目标价" }, limitations: ["尚缺久期缺口"] };
  const { rerender } = render(<InsuranceResearchCard data={data} />);
  expect(screen.getByText("新业务价值率：29.0 %")).toBeInTheDocument();
  expect(screen.getByText("原文 PDF 第 49 页")).toHaveAttribute("href", "https://example.com/report.pdf#page=49");
  expect(screen.getByText(/0.5992/)).toBeInTheDocument();
  expect(screen.getByText("尚缺久期缺口")).toBeInTheDocument();
  rerender(<InsuranceResearchCard data={{ ...data, price_to_ev: null }} />);
  expect(screen.getByText(/未计算/)).toBeInTheDocument();
});
