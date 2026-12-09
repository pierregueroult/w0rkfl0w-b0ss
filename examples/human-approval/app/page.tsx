export default function Home() {
  return (
    <main>
      <h1>Human approval</h1>
      <p>
        <code>POST /api/approvals</code> asks for an approval, <code>POST /api/approvals/:requestId/decision</code>{" "}
        decides it, <code>GET /api/runs/:runId</code> shows the run.
      </p>
    </main>
  );
}
