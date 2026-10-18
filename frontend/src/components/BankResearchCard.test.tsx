import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, expect, it } from "vitest";
import { BankResearchCard } from "./BankResearchCard";

afterEach(cleanup);
it("shows only applicable bank evidence and explicit missing state", () => {
  const { container, rerender } = render(<BankResearchCard />);
  expect(container).toBeEmptyDOMElement();
  rerender(<BankResearchCard data={{ status: "missing", message: "缺银行公告" }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("缺银行公告");
});
it("preserves entity, annualization, comparison period and source", () => {
  render(<BankResearchCard data={{ status: "available", report_date: "2026-06-30", reviewed_at: "2026-10-18", source_url: "https://example.com/bank.pdf", source_title: "银行半年报", metrics: [{ key: "nim", label: "净息差", value: "1.83", unit: "%", category: "盈利", scope: "集团", period: "2026年上半年", annualization: "年化", basis: "平均生息资产分母", comparison: "2025年同期1.88%", page: 9 }], limitations: ["缺NSFR"] }} />);
  expect(screen.getByText("净息差：1.83 %")).toBeInTheDocument();
  expect(screen.getByText(/2026年上半年 · 年化/)).toBeInTheDocument();
  expect(screen.getByText(/比较基期/)).toHaveTextContent("2025年同期1.88%");
  expect(screen.getByText("原文 PDF 第 9 页")).toHaveAttribute("href", "https://example.com/bank.pdf#page=9");
  expect(screen.getByText("缺NSFR")).toBeInTheDocument();
});
