const allowedUsers = ['YOUR_TELEGRAM_USER_ID'];
const apiBase = 'YOUR_FUNCTION_URL'.replace(/\/$/, '');
const m = $input.first().json.message;
if (!m || m.chat?.type !== 'private' || !allowedUsers.includes(String(m.from?.id))) return [];
return [{ json: {
  chatInput: String(m.text || 'Explain that this bot accepts text messages only.'),
  chatId: String(m.chat.id),
  sessionId: `ride:${m.chat.id}:${m.from.id}`,
  nowUtc: new Date().toISOString(),
  apiBase
} }];
