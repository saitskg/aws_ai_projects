const result = $input.first().json;
const text = typeof result.output === 'string' && result.output.trim()
  ? result.output : 'I could not retrieve the analytics response. Please retry; the workflow owner can inspect the execution.';
const chars = Array.from(text);
const output = [];
for (let i = 0; i < chars.length; i += 1800) {
  const chunk = chars.slice(i, i + 1800).join('')
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  output.push({ json: { chatId: $('Configure Message').first().json.chatId, text: chunk } });
}
return output;
