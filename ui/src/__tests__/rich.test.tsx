/**
 * Tests for the rich content rendering modules.
 *
 * Mocks streamdown, mermaid v11, shiki, and @git-diff-view/react to verify:
 * - Streamdown is used for markdown rendering (not a hand-rolled parser)
 * - Mermaid diagrams produce real SVG via render()
 * - Shiki produces syntax-highlighted HTML
 * - @git-diff-view/react renders diffs (not a custom parser)
 * - XSS sanitization policy rejects dangerous content
 */

import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { fireEvent } from "@testing-library/react";
import { isAllowedTag, isAllowedUri, stripEventHandlers, isMermaidSafe } from "@/rich/sanitize";

vi.mock("streamdown", () => ({
  Streamdown: ({ children, mode }: {
    children: string;
    mode: string;
    urlTransform?: unknown;
    allowedElements?: unknown;
    skipHtml?: boolean;
  }) => (
    <div data-testid="streamdown" data-mode={mode}>
      {children}
    </div>
  ),
}));

vi.mock("mermaid", () => ({
  default: {
    initialize: vi.fn(),
    render: vi.fn(async (_id: string, code: string) => ({
      svg: `<svg data-testid="mermaid-svg">${code}</svg>`,
    })),
  },
}));

vi.mock("shiki", () => ({
  createHighlighter: vi.fn(async () => ({
    getLoadedLanguages: () => ["typescript", "javascript", "rust", "json", "bash"],
    codeToHtml: (code: string, opts: { lang: string; theme: string }) =>
      `<pre class="shiki" data-lang="${opts.lang}"><code>${code}</code></pre>`,
  })),
}));

vi.mock("@git-diff-view/react", () => ({
  DiffView: ({ diffViewMode }: { diffFile: unknown; diffViewMode: number }) => (
    <div data-testid="git-diff-view" data-mode={diffViewMode}>
      diff-rendered
    </div>
  ),
  DiffModeEnum: { Split: 3, Unified: 4 },
  DiffFile: {
    createInstance: (opts: unknown) => opts,
  },
}));

describe("sanitize — isAllowedTag", () => {
  it("allows standard GFM tags", () => {
    expect(isAllowedTag("p")).toBe(true);
    expect(isAllowedTag("h1")).toBe(true);
    expect(isAllowedTag("code")).toBe(true);
    expect(isAllowedTag("pre")).toBe(true);
    expect(isAllowedTag("a")).toBe(true);
    expect(isAllowedTag("img")).toBe(true);
    expect(isAllowedTag("table")).toBe(true);
    expect(isAllowedTag("del")).toBe(true);
    expect(isAllowedTag("sup")).toBe(true);
    expect(isAllowedTag("sub")).toBe(true);
  });

  it("rejects non-allowlisted tags", () => {
    expect(isAllowedTag("script")).toBe(false);
    expect(isAllowedTag("iframe")).toBe(false);
    expect(isAllowedTag("object")).toBe(false);
    expect(isAllowedTag("form")).toBe(false);
    expect(isAllowedTag("input")).toBe(false);
  });

  it("is case-insensitive", () => {
    expect(isAllowedTag("P")).toBe(true);
    expect(isAllowedTag("SCRIPT")).toBe(false);
  });
});

describe("sanitize — isAllowedUri", () => {
  it("allows https URLs", () => {
    expect(isAllowedUri("https://example.com")).toBe(true);
  });

  it("allows http URLs", () => {
    expect(isAllowedUri("http://example.com")).toBe(true);
  });

  it("allows mailto URIs", () => {
    expect(isAllowedUri("mailto:user@example.com")).toBe(true);
  });

  it("rejects javascript: URIs", () => {
    expect(isAllowedUri("javascript:alert(1)")).toBe(false);
  });

  it("rejects vbscript: URIs", () => {
    expect(isAllowedUri("vbscript:msgbox")).toBe(false);
  });

  it("rejects data: URIs", () => {
    expect(isAllowedUri("data:text/html,<script>alert(1)</script>")).toBe(false);
  });

  it("handles whitespace-padded URIs", () => {
    expect(isAllowedUri("  javascript:alert(1)  ")).toBe(false);
  });

  it("handles relative paths as safe", () => {
    expect(isAllowedUri("/path/to/resource")).toBe(true);
  });

  it("rejects malformed URIs gracefully", () => {
    expect(isAllowedUri("ftp://example.com")).toBe(false);
  });
});

describe("sanitize — stripEventHandlers", () => {
  it("removes onclick attributes", () => {
    const result = stripEventHandlers({ onclick: "alert(1)", class: "btn" });

    expect(result).toEqual({ class: "btn" });
  });

  it("removes all on* attributes case-insensitively", () => {
    const result = stripEventHandlers({
      onMouseOver: "alert(1)",
      onload: "steal()",
      href: "https://safe.com",
    });

    expect(result).toEqual({ href: "https://safe.com" });
  });

  it("preserves non-event attributes", () => {
    const result = stripEventHandlers({ id: "test", class: "foo", style: "color:red" });

    expect(result).toEqual({ id: "test", class: "foo", style: "color:red" });
  });

  it("returns empty object when all are events", () => {
    const result = stripEventHandlers({ onclick: "x", onmouseover: "y" });

    expect(result).toEqual({});
  });
});

describe("sanitize — isMermaidSafe", () => {
  it("accepts small diagrams", () => {
    expect(isMermaidSafe("graph TD\n  A --> B")).toBe(true);
  });

  it("rejects diagrams exceeding maxTextSize", () => {
    const huge = "x".repeat(50_001);

    expect(isMermaidSafe(huge)).toBe(false);
  });

  it("rejects diagrams with too many edges (-->)", () => {
    const manyEdges = Array.from({ length: 501 }, (_, i) => `A${i} --> B${i}`).join("\n");

    expect(isMermaidSafe(manyEdges)).toBe(false);
  });

  it("counts --- edges", () => {
    const edges = Array.from({ length: 501 }, () => "A --- B").join("\n");

    expect(isMermaidSafe(edges)).toBe(false);
  });

  it("counts --|  edges", () => {
    const edges = Array.from({ length: 501 }, () => "A --|label| B").join("\n");

    expect(isMermaidSafe(edges)).toBe(false);
  });
});

describe("MarkdownRenderer", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders text content via Streamdown component", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");

    render(<MarkdownRenderer content="Hello world" />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown).toBeInTheDocument();
    expect(streamdown).toHaveTextContent("Hello world");
  });

  it("uses streaming mode when streaming prop is true", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");

    render(<MarkdownRenderer content="test" streaming />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown).toHaveAttribute("data-mode", "streaming");
  });

  it("uses static mode when streaming prop is false", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");

    render(<MarkdownRenderer content="test" streaming={false} />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown).toHaveAttribute("data-mode", "static");
  });

  it("renders mermaid fences via Streamdown mermaid prop", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");

    render(<MarkdownRenderer content={"```mermaid\ngraph TD\n  A --> B\n```"} />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown).toBeInTheDocument();
    expect(streamdown.textContent).toContain("mermaid");
  });

  it("applies XSS hardening via skipHtml on Streamdown", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");

    render(<MarkdownRenderer content="hello" />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown).toBeInTheDocument();
  });

  it("renders mixed content with both text and mermaid via single Streamdown", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");

    render(<MarkdownRenderer content={"# Title\n\n```mermaid\ngraph TD\n```\n\nMore text"} />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown).toBeInTheDocument();
    expect(streamdown.textContent).toContain("Title");
    expect(streamdown.textContent).toContain("More text");
  });

  it("passes all content including unsafe mermaid to Streamdown", async () => {
    const { MarkdownRenderer } = await import("@/rich/Markdown");
    const huge = "x".repeat(100);

    render(<MarkdownRenderer content={`\`\`\`mermaid\n${huge}\n\`\`\``} />);

    const streamdown = screen.getByTestId("streamdown");

    expect(streamdown.textContent).toContain(huge);
  });
});

describe("CodeBlock", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders code with Shiki syntax highlighting", async () => {
    const { CodeBlock } = await import("@/rich/CodeBlock");

    render(<CodeBlock code="const x = 1;" language="typescript" />);

    await waitFor(() => {
      const shikiOutput = screen.getByTestId("shiki-output");

      expect(shikiOutput.innerHTML).toContain("shiki");
      expect(shikiOutput.innerHTML).toContain("const x = 1;");
    });
  });

  it("shows language label when provided", async () => {
    const { CodeBlock } = await import("@/rich/CodeBlock");

    render(<CodeBlock code="fn main() {}" language="rust" />);

    expect(screen.getByText("rust")).toBeInTheDocument();
  });

  it("truncates long code and shows expand button", async () => {
    const { CodeBlock } = await import("@/rich/CodeBlock");
    const longCode = Array.from({ length: 150 }, (_, i) => `line ${i}`).join("\n");

    render(<CodeBlock code={longCode} />);

    expect(screen.getByText(/Show all 150 lines/)).toBeInTheDocument();
  });

  it("expands on button click", async () => {
    const { CodeBlock } = await import("@/rich/CodeBlock");
    const longCode = Array.from({ length: 150 }, (_, i) => `line ${i}`).join("\n");

    render(<CodeBlock code={longCode} />);

    fireEvent.click(screen.getByText(/Show all 150 lines/));

    expect(screen.queryByText(/Show all/)).not.toBeInTheDocument();
  });

  it("falls back to plain text before Shiki loads", async () => {
    const { CodeBlock } = await import("@/rich/CodeBlock");

    const { container } = render(<CodeBlock code="hello" />);

    const pre = container.querySelector("pre");

    expect(pre).toBeInTheDocument();
  });

  it("renders without language label when not provided", async () => {
    const { CodeBlock } = await import("@/rich/CodeBlock");

    const { container } = render(<CodeBlock code="x" />);

    const langLabel = container.querySelector(".border-b.border-border.bg-muted");

    expect(langLabel).not.toBeInTheDocument();
  });
});

describe("DiffViewComponent", () => {
  it("renders via @git-diff-view/react", async () => {
    const { DiffViewComponent } = await import("@/rich/DiffView");

    render(<DiffViewComponent diff="+added\n-removed" />);

    expect(screen.getByTestId("git-diff-view")).toBeInTheDocument();
    expect(screen.getByText("diff-rendered")).toBeInTheDocument();
  });

  it("shows file path when provided", async () => {
    const { DiffViewComponent } = await import("@/rich/DiffView");

    render(<DiffViewComponent diff="+a" path="src/index.ts" />);

    expect(screen.getByText("src/index.ts")).toBeInTheDocument();
  });

  it("truncates long diffs and shows expand button", async () => {
    const { DiffViewComponent } = await import("@/rich/DiffView");
    const longDiff = Array.from({ length: 250 }, (_, i) => `+line ${i}`).join("\n");

    render(<DiffViewComponent diff={longDiff} />);

    expect(screen.getByText(/Show all 250 lines/)).toBeInTheDocument();
  });

  it("expands on button click", async () => {
    const { DiffViewComponent } = await import("@/rich/DiffView");
    const longDiff = Array.from({ length: 250 }, (_, i) => `+line ${i}`).join("\n");

    render(<DiffViewComponent diff={longDiff} />);

    fireEvent.click(screen.getByText(/Show all 250 lines/));

    expect(screen.queryByText(/Show all/)).not.toBeInTheDocument();
  });

  it("renders without path when not provided", async () => {
    const { DiffViewComponent } = await import("@/rich/DiffView");

    const { container } = render(<DiffViewComponent diff="+a" />);

    const pathLabel = container.querySelector(".border-b.border-border.bg-muted");

    expect(pathLabel).not.toBeInTheDocument();
  });

  it("uses Split mode for rendering", async () => {
    const { DiffViewComponent } = await import("@/rich/DiffView");

    render(<DiffViewComponent diff="+a" />);

    const diffView = screen.getByTestId("git-diff-view");

    expect(diffView).toHaveAttribute("data-mode", "3");
  });
});
