const fs = require('fs');
const rl = require('readline').createInterface({ input: process.stdin });
const root = process.env.FIXTURE_ROOT;
const stage = process.env.FIXTURE_STAGE;
const event = (kind, extra = {}) => fs.appendFileSync(root+'/trace', JSON.stringify({kind,pid:process.pid,...extra})+'\n');
const send = x => process.stdout.write(JSON.stringify({jsonrpc:'2.0',...x})+'\n');
let sid, text;
const idle = reason => send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'state_update',state:'idle',stopReason:reason,background:[]}}});
process.on('SIGTERM', () => {
  event('term');
  if (fs.existsSync(root+'/hold_release')) {
    if (stage === 'sc6') fs.writeFileSync(root+'/holding', String(process.pid));
    setTimeout(() => process.exit(2), 5000).unref(); // Bound the hold even if the test driver dies.
    const timer = setInterval(() => { if (!fs.existsSync(root+'/hold_release')) {clearInterval(timer);process.exit(0)} },10);
  } else process.exit(0);
});
event('spawn');
rl.on('line', line => {
  const m = JSON.parse(line), p = m.params || {};
  if (!m.method) {
    event('permission_answer',{outcome:m.result?.outcome});
    if (m.result?.outcome?.optionId === 'once') {
      fs.appendFileSync(root+'/writes','x');
      event('write');
    }
    if (stage === 'sc6' || stage === 'writer') return; // Wait for session/cancel even after an answer.
    return idle('end_turn');
  }
  event(m.method);
  const reply = result => send({id:m.id,result});
  if (stage === m.method) return;
  if (m.method === 'initialize') return reply({protocolVersion:2,info:{name:'fixture'},capabilities:{session:{additionalDirectories:true}}});
  if (m.method === 'session/new' || m.method === 'session/resume') {
    sid = p.sessionId || 'fixture-native-'+process.pid;
    return reply({sessionId:sid});
  }
  if (m.method === 'session/set_config_option') return reply({});
  if (m.method === 'session/prompt') {
    text = p.prompt.map(b=>b.text||'').join('');
    if (stage === 'sc6' && text === 'done') {
      const group = Number(fs.readFileSync(root+'/holding', 'utf8'));
      try { process.kill(-group, 0); process.exit(2); }
      catch (e) { if (e.code !== 'ESRCH') throw e; }
    }
    event('prompt', stage === 'sc6' ? {sid,slot:text === 'permission' ? 'A' : text === 'done' ? 'B' : '?'} : {text,sid});
    reply({messageId:'msg-'+process.pid});
    if (text === 'permission') return send({id:900,method:'session/request_permission',params:{sessionId:sid,subject:{type:'tool_call',toolCall:{toolCallId:'tool',title:'secret full command',kind:stage === 'sc6' ? 'read' : 'edit',locations:[{path:process.cwd()+'/file'}]}},options:[{optionId:'once',kind:'allow_once',name:'Allow once'},{optionId:'forever',kind:'allow_always',name:'Always'}]}});
    const chunk = value => send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'agent_message_chunk',content:{type:'text',text:value}}}});
    if (text === 'flood') {
      for (let i=0; i<64; i++) chunk('x'.repeat(8192));
      return idle('end_turn');
    }
    if (text === 'done') return idle('end_turn');
    chunk('answer');
    return;
  }
  if (m.method === 'session/cancel') return idle(process.env.FIXTURE_CANCEL_REASON || 'cancelled');
  if (m.id !== undefined) reply({});
});
