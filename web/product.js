import { previewNotification, notificationTemplateError } from './experience.js';
const triggers={created:'工单创建',assignee_changed:'负责人发生变化',commented:'新增评论',awaiting_confirmation:'进入待确认',reopened:'工单重新打开',closed:'工单关闭'};
const actions={assign:'分配负责人',comment:'添加评论',notify:'发送站内通知'};
const recipients={creator:'工单创建人',assignee:'当前负责人'};
const reasons={priority_tie:'多条规则优先级相同，无法确定执行规则。',cycle_detected:'检测到规则重复触发，已停止。',depth_exceeded:'自动化连续触发次数达到上限。',rule_cancelled:'规则已停用或删除，原待执行操作不再继续。',stale_input:'工单已发生变化，本次自动化未执行。',operator_unavailable:'配置主管当前无执行权限。',recipient_missing:'当前没有负责人，未发送通知。',recipient_unavailable:'接收人已失效或不属于本组织。',recipient_forbidden:'接收人当前无权查看工单。',notification_content_invalid:'替换后的通知文本超出长度限制。',ALREADY_ASSIGNED:'目标已是当前负责人。',INVALID_STATE:'当前状态不允许此操作。',INVALID_ASSIGNEE:'目标不是当前团队的有效处理人员。',TEAM_UNAVAILABLE:'当前团队已停用。',weight_exceeds_quota_burst:'动作权重超出共享额度的单次上限。'};
export function createProductPages({api,shell,clearSuccess,profile,isManager,e,date,navigate,toast,errorText,currentRun,renderRoute,statusNames,priorityNames,categoryNames,readDraft,saveDraft,removeDraft}) {
 let auto=null,candidates={teams:[],assignees:[]},draft=null,editingId=null,base=null,blocked=false,inboxRequest=null;
 const key=()=> 'ticketpulse:automation-draft:'+profile().user.id;
 const clean=r=>{const {operator_id,generation,...rest}=r;return rest;};
 const summary=r=>'当 '+(triggers[r.trigger]||r.trigger)+' → '+(actions[r.action.kind]||r.action.kind)+(r.action.kind==='notify'?' · '+recipients[r.action.recipient]:'');
 const conditionSummary=c=>[c.status&&statusNames[c.status],c.priority&&('优先级 '+priorityNames[c.priority]),c.category&&categoryNames[c.category],c.team_id&&('团队 '+(candidates.teams.find(t=>t.id===c.team_id)?.name||'#'+c.team_id)),c.assignee_id&&('负责人 '+(candidates.assignees.find(t=>t.id===c.assignee_id)?.name||'#'+c.assignee_id)),c.unassigned&&'未分配负责人'].filter(Boolean).join('，且 ')||'无需额外条件';
 function managerOnly(){if(isManager())return true;shell('<div class="panel"><div class="empty"><strong>仅主管可以管理本组织自动化规则</strong><a href="/workspace" data-nav>返回工作台</a></div></div>','自动化');return false;}
 async function loadConfig(){const session=profile()?.csrf_token,run=currentRun();const config=await api('/automation');let options;try{options=await api('/search/options');}catch{options={teams:[],assignees:[]};}if(profile()?.csrf_token!==session||run!==currentRun())throw Error('页面或登录身份已变化，请重新读取配置。');auto=config;candidates=options;return auto;}
 async function automationPage(run){
  if(!managerOnly())return;
  shell('<div class="loading">正在读取自动化规则…</div>','自动化规则');
  try{await loadConfig();if(run!==currentRun())return;listRules();}catch(err){if(run===currentRun()&&profile())shell('<div class="panel panel-body"><div role="alert">'+e(errorText(err))+'</div><button data-go="/automation">重新加载</button></div>','自动化规则');}
 }
 function ruleCard(r){
  return '<article class="rule-card" data-rule="'+r.id+'"><div class="rule-top"><div><h3>'+e(r.name)+'</h3><p class="section-note">'+e(r.description||'')+'</p></div><span class="badge '+(r.enabled?'in_progress':'closed')+'">'+(r.enabled?'已启用':'已停用')+'</span></div><div class="rule-summary"><p><b>当</b> '+e(triggers[r.trigger])+'</p><p><b>如果</b> '+e(conditionSummary(r.condition))+'</p><p><b>那么</b> '+e(actions[r.action.kind])+(r.action.kind==='notify'?' · '+e(recipients[r.action.recipient]):r.action.kind==='assign'?' · '+e(candidates.assignees.find(u=>u.id===r.action.assignee_id)?.name||'#'+r.action.assignee_id):'')+'</p></div><div class="rule-bottom"><span class="section-note">优先级 '+r.priority+'</span><div class="product-actions"><a href="/automation/records?rule_id='+r.id+'" data-nav>执行记录</a><button class="small" data-edit="'+r.id+'">编辑</button><button class="small" data-toggle="'+r.id+'">'+(r.enabled?'停用':'启用')+'</button><button class="plain small" data-delete="'+r.id+'">删除</button></div></div></article>';
 }
 function closeEditor(){const dialog=document.querySelector('#rule-editor');if(dialog?.open)dialog.close();showSavedDraft();}
 function showSavedDraft(){
  const saved=readDraft(key()),host=document.querySelector('#draft-banner');if(!host)return;
  host.innerHTML=saved?'<div class="notice">有一份未提交的规则草稿。<button id="restore-rule">恢复草稿</button> <button id="discard-rule">放弃草稿</button></div>':'';
  if(saved){document.querySelector('#restore-rule').onclick=()=>{draft=saved.rule;editingId=saved.editingId;base=saved.base;blocked=base.catalog.revision!==auto.catalog.revision;editor();if(blocked)showConflict('规则配置已更新，请读取最新配置并核对草稿。');};document.querySelector('#discard-rule').onclick=()=>{removeDraft(key());host.replaceChildren();};}
 }
 function beginEditor(rule=null){
  const saved=readDraft(key());
  if(saved){toast('请先恢复或放弃未提交草稿，避免丢失输入。');return;}
  editingId=rule?.id||null;
  draft=rule?clean(structuredClone(rule)):{id:Math.max(0,...Object.keys(auto.catalog.generations||{}).map(Number))+1,name:'',description:'',priority:100,enabled:true,trigger:'created',condition:{},action:{kind:'notify',recipient:'creator',title:'工单 {{ticket_no}} 有新进展',content:'{{title}}：当前状态为{{status}}。',weight:1}};
  base=structuredClone(auto);blocked=false;editor();
 }
 function renderCollection(){
  const rules=auto.rule_set.rules||[],enabled=auto.catalog.enabled,host=document.querySelector('#rule-collection');
  if(!host)return;
  host.innerHTML='<div class="panel-head"><div><h2>本组织规则 <span class="section-note">'+rules.length+' / 32</span></h2><span class="section-note">规则配置版本 '+auto.catalog.revision+' · '+(enabled?'自动化已启用':'自动化已停用，新事件不执行')+'</span></div><div class="product-actions"><button id="module-toggle" class="small">'+(enabled?'停用自动化':'启用自动化')+'</button><button id="auto-refresh" class="plain small">刷新</button></div></div><div id="auto-error" class="notice" role="alert" hidden></div><div class="rule-list">'+(rules.length?rules.slice().sort((a,b)=>b.priority-a.priority).map(ruleCard).join(''):'<div class="empty"><strong>从一条规则开始</strong><span>例如：工单创建后分配，负责人变化后发送通知。</span></div>')+'</div>';
  document.querySelector('#auto-refresh').onclick=()=>renderRoute();
  document.querySelector('#module-toggle').onclick=()=>saveCollection(rules,!enabled);
  host.querySelectorAll('[data-edit]').forEach(b=>b.onclick=()=>beginEditor(rules.find(r=>r.id===Number(b.dataset.edit))));
  host.querySelectorAll('[data-toggle]').forEach(b=>b.onclick=()=>saveCollection(rules.map(r=>r.id===Number(b.dataset.toggle)?{...r,enabled:!r.enabled}:r),enabled));
  host.querySelectorAll('[data-delete]').forEach(b=>b.onclick=()=>{
    const id=Number(b.dataset.delete),r=rules.find(r=>r.id===id),dialog=document.querySelector('#rule-editor');
    dialog.innerHTML='<section class="panel panel-body"><h2 id="rule-editor-heading">删除“'+e(r.name)+'”</h2><p>删除后，这条规则原待执行的操作不再继续。历史执行记录仍保留。</p><button class="danger" id="confirm-delete">确认删除规则</button> <button id="cancel-delete">取消</button></section>';
    dialog.oncancel=()=>{};dialog.showModal();document.querySelector('#cancel-delete').onclick=closeEditor;document.querySelector('#confirm-delete').onclick=()=>saveCollection(rules.filter(r=>r.id!==id),enabled);
  });
 }
 function listRules(){
  shell('<div class="page-head"><div><div class="eyebrow">AUTOMATION</div><h1>让协作自动向前</h1><p class="subtitle">分配负责人、补充进展，或在关键时刻通知相关人员。</p></div><div class="product-actions"><a class="button-link" href="/automation/records" data-nav>执行记录</a><button class="primary" id="new-rule">＋ 新建规则</button></div></div><div class="notice">同一事件最多执行一个动作：优先级数值较高的规则胜出；最高优先级相同时不执行。胜出规则无法执行时，不改选其他规则。</div><div id="draft-banner"></div><section class="panel" id="rule-collection"></section><dialog id="rule-editor" aria-labelledby="rule-editor-heading"></dialog>','自动化规则');
  renderCollection();showSavedDraft();
  document.querySelector('#new-rule').onclick=()=>{if(auto.rule_set.rules.length>=32){toast('最多支持32条规则。');return;}beginEditor();};
 }
 async function saveCollection(rules,enabled){clearSuccess();const session=profile()?.csrf_token,run=currentRun();
  document.querySelectorAll('.content button').forEach(b=>b.disabled=true);
  try{await api('/automation',{method:'PUT',body:{expected_revision:auto.catalog.revision,enabled,rules:rules.map(clean)}});if(profile()?.csrf_token!==session||run!==currentRun())return;await loadConfig();if(run!==currentRun())return;listRules();toast('自动化配置已保存。');}catch(err){if(!profile()||profile()?.csrf_token!==session||run!==currentRun())return;closeEditor();const el=document.querySelector('#auto-error');if(el){el.hidden=false;el.textContent=err.code==='VERSION_CONFLICT'?'规则配置已被更新，请刷新后重新操作。未覆盖其他人的配置。':errorText(err);}document.querySelectorAll('.content button').forEach(b=>b.disabled=false);}
 }
 function select(name,label,entries,value,blank='不限制'){
  const options=entries.map(([id,text])=>[String(id),text]);if(value!==undefined&&value!==''&&!options.some(([id])=>id===String(value)))options.push([String(value),'当前不可用 #'+value]);
  return '<div class="field"><label for="rule-'+name+'">'+label+'</label><select id="rule-'+name+'" name="'+name+'">'+(blank!==null?'<option value="">'+blank+'</option>':'')+options.map(([id,text])=>'<option value="'+e(id)+'" '+(String(value)===id?'selected':'')+'>'+e(text)+'</option>').join('')+'</select></div>';
 }
 function editor(){
  const r=draft,c=r.condition;
  document.querySelector('#rule-editor').innerHTML='<section class="panel rule-editor"><div class="panel-head"><h2 id="rule-editor-heading">'+ (editingId?'编辑规则':'新建规则')+'</h2><button class="plain" id="close-editor">取消编辑</button></div><form id="rule-form" class="panel-body"><div class="form-grid"><div class="field"><label for="rule-name">规则名称</label><input id="rule-name" name="name" required maxlength="200" value="'+e(r.name)+'" placeholder="例如：解决完成后通知创建人"></div><div class="field"><label for="rule-priority">规则优先级</label><input type="number" id="rule-priority" name="priority" min="0" max="1000" required value="'+r.priority+'"></div></div><div class="field"><label for="rule-description">规则描述</label><textarea id="rule-description" name="description" maxlength="1000" placeholder="说明这条规则要解决的协作问题">'+e(r.description)+'</textarea></div><label class="check-row"><input type="checkbox" name="enabled" '+(r.enabled?'checked':'')+'> 启用此规则</label><div class="eca-step"><div class="eca-label"><span>1</span><h3>当</h3><p>发生以下事件</p></div><div class="eca-controls">'+select('trigger','触发事件',Object.entries(triggers),r.trigger,null)+'</div></div><div class="eca-step"><div class="eca-label"><span>2</span><h3>如果</h3><p>同时满足所有条件</p></div><div class="eca-controls"><div class="form-grid">'+select('status','工单状态',Object.entries(statusNames),c.status)+select('ticket_priority','工单优先级',Object.entries(priorityNames),c.priority)+select('category','工单类别',Object.entries(categoryNames),c.category)+select('team_id','当前负责团队',candidates.teams.map(u=>[u.id,u.name]),c.team_id||'')+select('assignee_id','当前负责人',candidates.assignees.map(u=>[u.id,u.name]),c.assignee_id||'')+'</div><label class="check-row"><input type="checkbox" name="unassigned" '+(c.unassigned?'checked':'')+'> 尚未分配负责人</label><p class="section-note">不限制的字段不参与判断，已选择的条件按“且”组合。</p></div></div><div class="eca-step"><div class="eca-label"><span>3</span><h3>那么</h3><p>执行一个动作</p></div><div class="eca-controls">'+select('action_kind','执行动作',Object.entries(actions).filter(([kind])=>kind!=='notify'||profile().notifications_enabled),r.action.kind,null)+'<div id="action-config"></div></div></div><div id="editor-error" role="alert" class="notice" hidden></div><div id="editor-conflict"></div><div class="form-actions"><button type="button" id="footer-cancel-editor">取消编辑，保留草稿</button><button class="primary" id="save-rule" type="submit" '+(blocked?'disabled':'')+'>保存规则</button><span class="section-note">保存后适用于新的用户操作；已经开始的连续触发仍使用当时的规则配置。</span></div></form></section>';
  renderAction();const form=document.querySelector('#rule-form');form.addEventListener('input',persist);form.addEventListener('change',persist);
  form.elements.unassigned.onchange=()=>{if(form.elements.unassigned.checked)form.elements.assignee_id.value='';persist();};form.elements.assignee_id.onchange=()=>{if(form.elements.assignee_id.value)form.elements.unassigned.checked=false;persist();};
  form.elements.action_kind.onchange=()=>{const kind=form.elements.action_kind.value;draft.action={kind,weight:r.action.weight||1};if(kind==='assign')draft.action.assignee_id=0;if(kind==='comment')draft.action.content='';if(kind==='notify')Object.assign(draft.action,{recipient:'creator',title:'工单 {{ticket_no}} 有新进展',content:'{{title}}：当前状态为{{status}}。'});renderAction();persist();};
  document.querySelector('#close-editor').onclick=()=>{if(form.dataset.saving==='true')return;persist();closeEditor();toast('未保存，草稿已保留。');};document.querySelector('#footer-cancel-editor').onclick=document.querySelector('#close-editor').onclick;
  form.onsubmit=async event=>{
    event.preventDefault();if(blocked||form.dataset.saving==='true')return;
    clearSuccess();persist();const validation=validateEditor();
    if(validation){document.querySelector('#editor-error').hidden=false;document.querySelector('#editor-error').textContent=validation;return;}
    const session=profile()?.csrf_token,run=currentRun(),actor=profile().user.id;
    const currentEditor=()=>profile()?.csrf_token===session&&run===currentRun()&&form.isConnected&&document.querySelector('#rule-form')===form;
    const rule=structuredClone(draft),rules=(base.rule_set.rules||[]).map(clean).filter(r=>r.id!==rule.id);rules.push(rule);
    const controls=[...form.elements,document.querySelector('#close-editor')].filter(Boolean),states=controls.map(c=>c.disabled);
    form.dataset.saving='true';controls.forEach(c=>c.disabled=true);
    try{
      await api('/automation',{method:'PUT',body:{expected_revision:base.catalog.revision,enabled:base.catalog.enabled,rules}});
      if(!currentEditor())return;
      await loadConfig();if(!currentEditor())return;
      removeDraft('ticketpulse:automation-draft:'+actor);listRules();toast('规则已保存。');
    }catch(err){
      if(!currentEditor())return;
      controls.forEach((c,i)=>{if(c.isConnected)c.disabled=states[i];});
      document.querySelector('#editor-error').hidden=false;
      document.querySelector('#editor-error').textContent=err.code==='VERSION_CONFLICT'?'规则配置已被其他人更新，草稿已保留。':errorText(err);
      blocked=err.code==='VERSION_CONFLICT'||err.code==='NETWORK_UNKNOWN'||err.status>=500||err.status===403;
      document.querySelector('#save-rule').disabled=blocked;
      if(blocked)showConflict(err.status===403?'当前权限已变化，请重新登录后核对。':'请读取最新配置，核对后再决定是否应用这份草稿。');
    }finally{if(form.isConnected)form.dataset.saving='false';}
  };const dialog=document.querySelector('#rule-editor');dialog.oncancel=event=>{event.preventDefault();if(form.dataset.saving==='true')return;persist();closeEditor();};if(!dialog.open)dialog.showModal();
 }
 function renderAction(){const a=draft.action;document.querySelector('#action-config').innerHTML=a.kind==='assign'?select('target_assignee','分配给',candidates.assignees.map(u=>[u.id,u.name]),a.assignee_id||'','请选择处理人员'):(a.kind==='notify'?select('recipient','通知接收人',Object.entries(recipients),a.recipient,null)+'<div class="field"><label for="notification-title">通知标题</label><input id="notification-title" name="notification_title" required maxlength="200" value="'+e(a.title)+'"></div>':'')+(a.kind==='assign'?'':'<div class="field"><label for="notification-content">'+(a.kind==='notify'?'通知正文':'评论内容')+'</label><textarea id="notification-content" name="content" required maxlength="2000">'+e(a.content)+'</textarea></div>')+(a.kind==='notify'?'<p class="section-note">白名单变量：{{ticket_no}}、{{title}}、{{status}}、{{priority}}。通知不会改变工单进度，也不会触发新规则。</p><section class="notification-preview" aria-live="polite"><h3>通知实时预览 · 示例工单</h3><p class="section-note">仅使用合成示例（会议室网络、待确认、高优先级），不执行真实规则。</p><div id="preview-title"></div><div id="preview-body"></div><small id="preview-error" class="error-line"></small></section>':'');updatePreview();}
 function persist(){const f=document.querySelector('#rule-form');if(!f)return;draft={...draft,name:f.elements.name.value,description:f.elements.description.value,priority:Number(f.elements.priority.value),enabled:f.elements.enabled.checked,trigger:f.elements.trigger.value,condition:{}};for(const name of ['status','category'])if(f.elements[name].value)draft.condition[name]=f.elements[name].value;if(f.elements.ticket_priority.value)draft.condition.priority=f.elements.ticket_priority.value;for(const name of ['team_id','assignee_id'])if(f.elements[name].value)draft.condition[name]=Number(f.elements[name].value);if(f.elements.unassigned.checked)draft.condition.unassigned=true;draft.action.kind=f.elements.action_kind.value;if(draft.action.kind==='assign')draft.action.assignee_id=Number(f.elements.target_assignee.value);else draft.action.content=f.elements.content.value;if(draft.action.kind==='notify'){draft.action.title=f.elements.notification_title.value;draft.action.recipient=f.elements.recipient.value;}saveDraft(key(),{rule:draft,editingId,base});updatePreview();}
 function updatePreview(){
  const form=document.querySelector('#rule-form');if(!form||draft.action.kind!=='notify')return;
  const sample={ticket_no:'TP-DEMO-0001',title:'会议室网络恢复验证',status:'待确认',priority:'高'};
  const title=previewNotification(form.elements.notification_title.value,200,sample),body=previewNotification(form.elements.content.value,2000,sample);
  document.querySelector('#preview-title').textContent=title.value||'通知标题待完善';document.querySelector('#preview-body').textContent=body.value||'通知正文待完善';
  document.querySelector('#preview-error').textContent=[title.error&&'通知标题：'+title.error,body.error&&'通知正文：'+body.error].filter(Boolean).join(' ');
 }
 function validateEditor(){
  const form=document.querySelector('#rule-form');
  if(new TextEncoder().encode(draft.name).length>200)return '规则名称：最多200字节，请缩短名称。';
  if(draft.action.kind==='assign'&&!draft.action.assignee_id)return '分配给：请选择当前处理人员。';
  if(draft.action.kind==='notify'){
    const sample={ticket_no:'TP-DEMO-0001',title:'会议室网络恢复验证',status:'待确认',priority:'高'};
    for(const [label,value,max] of [['通知标题',draft.action.title,200],['通知正文',draft.action.content,2000]]){const error=notificationTemplateError(value,max);if(error)return label+'：'+error;}
  }
  return '';
 }
 function describeRule(r){return r?r.name+' · '+(r.enabled?'已启用':'已停用')+' · 优先级 '+r.priority+' · '+summary(r)+' · '+conditionSummary(r.condition)+' · '+(r.description||'')+' · '+(r.action.kind==='assign'?'负责人 #'+r.action.assignee_id:(r.action.title||'')+' '+(r.action.content||'')):'当前不存在';}
 function showConflict(message){
  const host=document.querySelector('#editor-conflict');host.innerHTML='<div class="notice">'+e(message)+' <button type="button" id="read-latest-config">读取最新配置</button><div id="latest-config"></div></div>';
  document.querySelector('#read-latest-config').onclick=async()=>{
    const session=profile()?.csrf_token,run=currentRun(),form=document.querySelector('#rule-form'),button=document.querySelector('#read-latest-config');persist();button.disabled=true;
    try{await loadConfig();if(session!==profile()?.csrf_token||run!==currentRun())return;renderCollection();if(!form.isConnected||document.querySelector('#rule-form')!==form||document.querySelector('#read-latest-config')!==button||!document.querySelector('#rule-editor').open)return;
      // Update the surrounding cards only; do not replace the editor or its original base.
      const old=(base.rule_set.rules||[]).find(r=>r.id===draft.id),latest=(auto.rule_set.rules||[]).find(r=>r.id===draft.id);
      document.querySelector('#latest-config').innerHTML='<p>原配置版本 '+base.catalog.revision+'：'+e(old?describeRule(old):'尚未创建')+'</p><p>最新配置版本 '+auto.catalog.revision+'：'+e(describeRule(latest))+'</p><p>核对后，可将草稿应用到最新规则配置；其他规则保留最新内容。</p><button id="apply-draft" type="button">将草稿应用到最新配置</button>';
      document.querySelector('#apply-draft').onclick=()=>{persist();base=structuredClone(auto);blocked=false;saveDraft(key(),{rule:draft,editingId,base});document.querySelector('#save-rule').disabled=false;document.querySelector('#editor-conflict').innerHTML='<div class="notice">草稿已准备，尚未保存。请核对后点击保存规则。</div>';};
    }catch(err){if(session===profile()?.csrf_token&&run===currentRun()&&form.isConnected)toast(errorText(err));}finally{if(button.isConnected)button.disabled=false;}
  };
 }
 async function fetchInbox(){const session=profile()?.csrf_token;if(inboxRequest?.session===session)return inboxRequest.promise;const request={session,promise:null};request.promise=api('/notifications').then(result=>{if(profile()?.csrf_token===session){const count=document.querySelector('#unread-count');if(count){count.textContent=result.unread||'';count.hidden=!result.unread;}const icon=document.querySelector('#message-link');if(icon)icon.setAttribute('aria-label','消息中心'+(result.unread?'，'+result.unread+'条未读':''));}return result;}).finally(()=>{if(inboxRequest===request)inboxRequest=null;});inboxRequest=request;return request.promise;}
 async function refreshUnread(){if(!profile()?.notifications_enabled||document.visibilityState==='hidden')return;try{await fetchInbox();}catch{const icon=document.querySelector('#message-link');if(icon)icon.setAttribute('aria-label','消息中心，暂时无法读取');}}
 async function notificationsPage(run){if(!profile().notifications_enabled){shell('<div class="empty">站内通知尚未安装。</div>','消息中心');return;}shell('<div class="page-head"><div><div class="eyebrow">NOTIFICATIONS</div><h1>消息中心</h1><p class="subtitle">在关键节点收到提醒，及时跟进工单协作。</p></div><div class="product-actions"><button id="inbox-refresh">刷新</button><button id="read-all">全部标记已读</button></div></div><section class="panel" id="inbox"><div class="loading">正在读取消息…</div></section>','消息中心');
  const before=Number(new URL(location.href).searchParams.get('before'))||0;
  try{const result=before?await api('/notifications?before='+before):await fetchInbox();if(run!==currentRun())return;document.querySelector('#inbox').innerHTML='<div class="panel-head"><h2>'+result.unread+' 条未读消息</h2><span class="section-note">页面可见时每30秒更新</span></div>'+(result.items.length?result.items.map(n=>'<article class="notification '+(!n.read_at?'unread':'')+'" data-notification="'+n.id+'"><span class="notification-dot"></span><div><h3>'+(n.accessible?'<a href="/tickets/'+n.ticket_id+'" data-notification-link="'+n.id+'">'+e(n.title)+'</a>':e(n.title))+'</h3><p>'+e(n.body||(!n.accessible?'当前权限已变化，通知内容已隐藏。':''))+'</p><span class="section-note">'+e(date(n.created_at))+' · '+(n.read_at?'已读':'未读')+'</span></div>'+(!n.read_at?'<button class="plain small" data-read="'+n.id+'">标记已读</button>':'')+'</article>').join(''):'<div class="empty"><div class="empty-icon">♧</div><strong>还没有消息</strong><span>与你有关的自动化通知会保存在这里。</span></div>')+'<div class="pagination"><a href="/notifications" data-nav>最新消息</a>'+(result.has_more?'<a href="/notifications?before='+result.next_before+'" data-nav>更早的消息</a>':'')+'</div>';
   document.querySelectorAll('[data-read]').forEach(b=>b.onclick=async()=>{b.disabled=true;try{await api('/notifications/read',{method:'POST',body:{id:Number(b.dataset.read)}});await renderRoute();}catch(err){toast(errorText(err));b.disabled=false;}});
   document.querySelectorAll('[data-notification-link]').forEach(a=>a.onclick=async event=>{event.preventDefault();try{await api('/notifications/read',{method:'POST',body:{id:Number(a.dataset.notificationLink)}});navigate(a.getAttribute('href'));}catch(err){toast(errorText(err));}});
   document.querySelector('#read-all').disabled=result.unread===0;document.querySelector('#read-all').onclick=async event=>{event.currentTarget.disabled=true;try{await api('/notifications/read',{method:'POST',body:{all:true}});await renderRoute();}catch(err){toast(errorText(err));}};
  }catch(err){if(run===currentRun()&&profile())document.querySelector('#inbox').innerHTML='<div class="empty" role="alert">'+e(errorText(err))+'</div>';}
  const refresh=document.querySelector('#inbox-refresh');if(refresh)refresh.onclick=()=>renderRoute();
 }
 async function recordsPage(run){
  if(!managerOnly())return;
  const params=new URL(location.href).searchParams,page=Math.max(1,Number(params.get('page'))||1);
  const field=(name,label,placeholder)=>'<div class="field"><label for="record-'+name+'">'+label+'</label><input id="record-'+name+'" name="'+name+'" value="'+e(params.get(name)||'')+'" placeholder="'+placeholder+'" maxlength="'+(name==='rule_name'?200:64)+'"></div>';
  shell('<div class="page-head"><div><div class="eyebrow">EXECUTION HISTORY</div><h1>自动化执行记录</h1><p class="subtitle">查看当时的规则配置、执行结果和停止原因。</p></div><a href="/automation" data-nav>管理规则</a></div><section class="panel panel-body"><form id="records-filter"><div class="records-filter">'+field('rule_name','规则名称','按当时规则名称查找')+field('ticket_no','工单号','精确工单号')+'<div class="field"><label for="record-state">执行状态</label><select id="record-state" name="state"><option value="">全部状态</option><option value="applied" '+(params.get('state')==='applied'?'selected':'')+'>已执行</option><option value="skipped" '+(params.get('state')==='skipped'?'selected':'')+'>未执行（拒绝 / 跳过）</option></select></div><button type="submit">筛选记录</button></div><details><summary>按内部ID筛选</summary><div class="form-grid">'+field('rule_id','规则 ID','全部规则')+field('ticket_id','工单 ID','全部工单')+'</div></details></form></section><div id="records" class="loading">正在读取记录…</div>','执行记录');
  document.querySelector('#records-filter').onsubmit=event=>{event.preventDefault();const next=new URLSearchParams();for(const [key,val] of new FormData(event.currentTarget))if(val)next.set(key,val);navigate('/automation/records?'+next);};
  try{
    const result=await api('/automation/records?'+params);if(run!==currentRun())return;
    const target=document.querySelector('#records');target.className='record-list';
    target.innerHTML=(result.items.length?result.items.map(r=>{
      const reason=r.reason?(reasons[r.reason]||'本次自动化未执行，请展开详情查看错误码。'):(r.effect_kind==='notification'?'已发送站内通知。':'已完成工单操作。');
      const steps=r.path.map(step=>'<li>'+e(step.rule_name||'规则 #'+step.rule_id)+' · 工单 #'+step.ticket_id+'</li>').join('');
      return '<article class="panel record-card"><div class="rule-top"><div><h3>'+e(r.rule_name||'未确定执行规则')+' <span class="section-note">规则配置版本 '+r.rule_set_revision+'</span></h3><a href="/tickets/'+r.ticket_id+'" data-nav>'+e(r.ticket_no)+'</a> <span class="section-note">触发于 '+e(date(r.triggered_at))+'</span></div><span class="badge '+(r.state==='applied'?'in_progress':'closed')+'">'+(r.state==='applied'?'已执行':'未执行')+'</span></div><p class="record-result">'+e(reason)+'</p><details><summary>执行身份与因果详情</summary><p class="section-note">以下是当时的执行信息，不随规则后续修改而变化。</p><ol class="causal-steps"><li>用户操作触发自动化</li>'+steps+'<li>'+e(r.rule_name||'规则选择')+'：'+(r.state==='applied'?'完成本次操作':'停止执行')+'</li></ol><dl class="identity-grid"><dt>错误码 / 原因</dt><dd>'+e(r.reason||'无')+'</dd><dt>工单版本</dt><dd>'+r.input_version+(r.output_version?' → '+r.output_version:'（未新增版本）')+'</dd><dt>Root Event ID</dt><dd>'+e(r.input_causality?.root_event_id||'历史记录未保存')+'</dd><dt>Execution ID</dt><dd>'+e(r.execution_id||'无胜出规则')+'</dd><dt>Parent ID</dt><dd>'+e(r.input_causality?.execution_id||'无，来自用户操作')+'</dd><dt>命中规则ID</dt><dd>'+e(r.matches.join('、'))+'</dd><dt>完成时间</dt><dd>'+e(date(r.completed_at))+'</dd></dl><h4>当时的冻结规则配置</h4><pre class="frozen-rule">'+e(JSON.stringify(r.rule||null,null,2))+'</pre></details></article>';
    }).join(''):'<div class="panel empty"><strong>暂无执行记录</strong><span>无规则命中的事件不记录；名称只匹配当时胜出规则。</span></div>')+'<div class="pagination"><button id="records-prev" '+(page<=1?'disabled':'')+'>上一页</button><span>第 '+page+' 页</span><button id="records-next" '+(!result.has_more?'disabled':'')+'>下一页</button></div>';
    for(const [id,p] of [['records-prev',page-1],['records-next',page+1]])document.querySelector('#'+id).onclick=()=>{params.set('page',p);navigate('/automation/records?'+params);};
  }catch(err){if(run===currentRun()&&profile())document.querySelector('#records').innerHTML='<div class="panel empty" role="alert">'+e(errorText(err))+'</div>';}
 }
 setInterval(()=>{if(!profile()||document.visibilityState==='hidden')return;if(location.pathname==='/notifications')renderRoute();else refreshUnread();},30000);
 document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible')refreshUnread();});
 return {automationPage,notificationsPage,recordsPage,refreshUnread};
}
