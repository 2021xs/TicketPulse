import test from 'node:test';
import assert from 'node:assert/strict';
import {defaultRoute,internalRoute,searchReturn,previewNotification,notificationTemplateError} from '../../web/experience.js';

test('role defaults preserve a separately validated deep link',()=>{
 assert.equal(defaultRoute('agent'),'/workspace?view=assigned_to_me&status=pending&status=in_progress');
 assert.equal(defaultRoute('supervisor'),'/analytics');
 assert.equal(defaultRoute('requester'),'/workspace?view=created_by_me');
 const origin='http://127.0.0.1:18103';
 assert.equal(internalRoute('/tickets/100',origin),'/tickets/100');
 const search='/search?q=%E7%BD%91%E7%BB%9C&status=pending&cursor=opaque&page=2';
 assert.equal(searchReturn(search,origin),search);
 for(const path of ['//other.example/search','https://other.example/search','/\\other.example/search','/\\[bad','/\\evil.test:bad/search','/\\%xx/search','/login','/searcher','/search/../tickets/100'])assert.equal(searchReturn(path,origin),null);
});
test('preview keeps sample fields literal and rejects unsupported or expanded content',()=>{
 const sample={ticket_no:'TP-DEMO',title:'<svg onload="bad()">{{status}}',status:'待确认',priority:'高'};
 assert.equal(previewNotification('{{title}}',200,sample).value,sample.title);
 assert.match(previewNotification('{{unsupported}}',200,sample).error,/白名单/);
 assert.match(previewNotification('{{title}}',10,sample).error,/超过/);
 assert.match(previewNotification('   ',200,sample).error,/填写/);
});

test('example expansion warning does not reject a valid server template',()=>{assert.equal(notificationTemplateError('{{title}}{{title}}',200),'');assert.match(previewNotification('{{title}}{{title}}',200,{title:'x'.repeat(110)}).error,/超过/);});
