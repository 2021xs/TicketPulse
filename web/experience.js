// Small shared presentation helpers; no identity or authorization decisions live here.
export function defaultRoute(role) {
  if (role === 'supervisor' || role === 'admin') return '/analytics';
  if (role === 'agent') return '/workspace?view=assigned_to_me&status=pending&status=in_progress';
  return '/workspace?view=created_by_me';
}

export function internalRoute(path, origin) {
  if (typeof path !== 'string' || !path.startsWith('/') || path.startsWith('//') || path.length > 16384) return null;
  let url;
  try { url = new URL(path, origin); } catch { return null; }
  if (url.origin !== origin || !(/^\/(workspace|search|analytics|notifications|automation(?:\/records)?|tickets\/(?:new|\d+))$/.test(url.pathname))) return null;
  return url.pathname + url.search;
}

export function searchReturn(path, origin) {
  const route = internalRoute(path, origin);
  return route && new URL(route, origin).pathname === '/search' ? route : null;
}

export function notificationTemplateError(text, limit) {
	if (!text.trim() || [...text].length > limit) return '请填写1–'+limit+'个字符。';
  const remainder = text.replace(/\{\{(ticket_no|title|status|priority)\}\}/g, '');
	if (remainder.includes('{{') || remainder.includes('}}')) return '含不支持的变量；请使用白名单中的四种工单变量。';
	return '';
}

export function previewNotification(text, limit, sample) {
	// Sample expansion warnings must not change which templates the server accepts.
	const error = notificationTemplateError(text, limit);
	if (error) return {error};
	const tokens = {ticket_no:sample.ticket_no,title:sample.title,status:sample.status,priority:sample.priority};
  const value = text.replace(/\{\{(ticket_no|title|status|priority)\}\}/g, (_,key)=>tokens[key]);
  return [...value].length > limit ? {error:'示例展开后超过'+limit+'个字符，请缩短文本。'} : {value};
}
