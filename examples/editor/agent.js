// A deterministic agent: no model, credentials or access to the editor DOM.
export function propose({revision, markdown, threads}) {
  const source = Array.from(markdown);
  const edits = [], actions = [];
  for (const {id, start, quote, messages, resolved} of threads) {
    if (resolved || start < 0) continue;
    const request = messages.at(-1).body.match(/^replace with:\s*([\s\S]+)$/i);
    const text = request?.[1].trim();
    if (!text || text === quote) continue;
    if (source.slice(start, start + Array.from(quote).length).join("") !== quote) {
      throw new Error("The passage moved. Review again.");
    }
    edits.push({start, before: quote, text});
    actions.push({id, reply: "Replaced the selected passage as requested.", resolve: true});
  }
  edits.sort((a, b) => a.start - b.start);
  for (let i = 1; i < edits.length; i++) {
    const previous = edits[i - 1];
    if (previous.start + Array.from(previous.before).length > edits[i].start) {
      throw new Error("Two requests overlap. Resolve one before reviewing again.");
    }
  }
  return {base: revision, author: "Copy desk", edits, actions};
}
