import { test, expect } from '@playwright/test';
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
const root = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const marker = JSON.parse(readFileSync(resolve(root, process.env.TICKETPULSE_M6_PROJECT_MARKER)));
if (!marker.runtime.includes('/.local/m6-final/project-runs/') || !/^ticketpulse_test_m6_[a-f0-9]{16}$/.test(marker.schema) || marker.api !== '127.0.0.1:18103') throw Error('Owned M6 project required');
const login = JSON.parse(readFileSync(resolve(marker.runtime, 'login.json')));
async function signIn(page, user) {
 await page.context().clearCookies();
 await page.goto('/login');
 await page.getByLabel('账号', { exact: true }).fill(user);
 await page.getByLabel('密码', { exact: true }).fill(login.password);
 await page.getByRole('button', { name: '登录', exact: true }).click();
 await expect(page).toHaveURL(user==='supervisor'||user==='admin'?/analytics/:/workspace/);
}
async function api(page, method, path, body) {
 return page.evaluate(async ({method,path,body}) => {
  const me = await fetch('/api/v1/me'); const identity = await me.json();
  const r=await fetch('/api/v1'+path,{method,headers:{'Content-Type':'application/json','X-CSRF-Token':identity.csrf_token},body:body===undefined?undefined:JSON.stringify(body)});
  return {status:r.status,body:await r.json()};
 },{method,path,body});
}
let id, ticketNo;
test('创建后自动分配和接手通知，用户权限与新版本可见',async({page},info)=>{
 await signIn(page,'alice');
 const input={request_id:'m6-browser-'+randomUUID(),title:'浏览器验证自动分配网络工单',description:'固定回归输入，请验证自动交接。',category:'network',priority:'urgent'};
 const made=await api(page,'POST','/tickets',input);expect(made.status).toBe(201);id=made.body.ticket.id;ticketNo=made.body.ticket.ticket_no;
 const replay=await api(page,'POST','/tickets',input);expect(replay.status).toBe(200);expect(replay.body.ticket.id).toBe(id);
 let detail;
 await expect.poll(async()=>{detail=await api(page,'GET','/tickets/'+id);return detail.body.ticket.version;}).toBe(2);
 expect(detail.body.ticket.assignee_id).toBe(3);expect(detail.body.comments).toHaveLength(0);expect(detail.body.history).toHaveLength(2);
 expect(detail.body.history[1].causality.path).toHaveLength(1);expect(detail.body.history[1].causality.root_event_id).toBe(detail.body.history[0].causality.root_event_id);
 await page.goto('/tickets/'+id);await expect(page.getByText('浏览器验证自动分配网络工单',{exact:true})).toBeVisible();
 const denied=await api(page,'GET','/automation');expect(denied.status).toBe(403);
 writeFileSync(info.outputPath('auto-detail.json'),JSON.stringify(detail,null,2));
 await page.screenshot({path:info.outputPath('auto-detail.png'),fullPage:true});
});
test('原负责人处理、解决与用户关闭保持版本合同',async({page},info)=>{
 expect(id).toBeTruthy();await signIn(page,'it-agent');
 const start=await api(page,'POST','/tickets/start',{ticket_id:id,expected_version:2});expect(start.status).toBe(200);expect(start.body.ticket.version).toBe(3);
 const solve=await api(page,'POST','/tickets/resolve',{ticket_id:id,expected_version:3,resolution_note:'已恢复网络连接，固定浏览器回归。'});expect(solve.status).toBe(200);expect(solve.body.ticket.version).toBe(4);
 await signIn(page,'alice');
 const reopen=await api(page,'POST','/tickets/reopen',{ticket_id:id,expected_version:4});expect(reopen.status).toBe(200);expect(reopen.body.ticket.version).toBe(5);expect(reopen.body.ticket.assignee_id).toBe(3);
 await signIn(page,'it-agent');
 const resolvedAgain=await api(page,'POST','/tickets/resolve',{ticket_id:id,expected_version:5,resolution_note:'再次核对网络，固定浏览器回归。'});expect(resolvedAgain.status).toBe(200);
 await signIn(page,'alice');
 const close=await api(page,'POST','/tickets/close',{ticket_id:id,expected_version:6});expect(close.status).toBe(200);expect(close.body.ticket.status).toBe('closed');
 const stale=await api(page,'POST','/tickets/close',{ticket_id:id,expected_version:6});expect(stale.status).toBe(409);
 const detail=await api(page,'GET','/tickets/'+id);expect(detail.body.history).toHaveLength(7);expect(detail.body.comments).toHaveLength(0);expect(detail.body.history[6].causality.path).toHaveLength(0);
 writeFileSync(info.outputPath('lifecycle.json'),JSON.stringify({start,solve,reopen,resolvedAgain,close,stale,detail},null,2));
});
test('Search 首见、主管配置和 Gold 看板仍正确',async({page},info)=>{
 await signIn(page,'supervisor');
 const config=await api(page,'GET','/automation');expect(config.status).toBe(200);expect(config.body.rule_set.rules).toHaveLength(2);
 let search;
 await expect.poll(async()=>{search=await api(page,'GET','/search/tickets?ticket_no='+ticketNo+'&sort=id&order=asc&page_size=1');return search.body.items?.[0]?.version;}).toBe(7);
 const gold=await api(page,'GET','/analytics?start=2026-11-01&end=2026-11-04');expect(gold.status).toBe(200);expect(gold.body.overview.created).toBe(10);expect(gold.body.overview.first_resolved).toBe(6);expect(gold.body.overview.average_first_resolution_seconds).toBe(60600);
 await page.goto('/tickets/'+id);await expect(page.getByText('浏览器验证自动分配网络工单',{exact:true})).toBeVisible();
 writeFileSync(info.outputPath('search-gold-config.json'),JSON.stringify({config,search,gold},null,2));
});
