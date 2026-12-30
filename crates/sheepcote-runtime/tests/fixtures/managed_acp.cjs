const fs = require('fs');
const rl = require('readline').createInterface({ input: process.stdin });
const root = process.env.FIXTURE_ROOT;
const stage = process.env.FIXTURE_STAGE;
const event = (kind, extra = {}) => fs.appendFileSync(root+'/trace', JSON.stringify({kind,pid:process.pid,...extra})+'\n');
const send = x => process.stdout.write(JSON.stringify({jsonrpc:'2.0',...x})+'\n');
if (stage === 'sc6') {
  try { fs.writeFileSync('.sc6-write-check', 'x', {flag:'wx'}); process.exit(2); }
  catch (e) { if (e.code !== 'EROFS') throw e; }
}
if (process.argv[2] === '--mcp') {
  if (!process.env.FIXTURE_TOKEN) process.exit(2);
  process.on('SIGTERM', () => { event('mcp_term'); process.exit(0); });
  rl.on('close', () => {
    if (!fs.existsSync(root+'/hold_orphan')) return process.exit(0);
    event('orphan'); // Keep a non-leader alive after Worker and ACP have both exited.
    fs.writeFileSync(root+'/orphan', String(process.pid));
    setTimeout(() => process.exit(2), 15000).unref();
    setInterval(() => { if (!fs.existsSync(root+'/hold_orphan')) process.exit(0); }, 10);
  });
  rl.on('line', line => {
    const m = JSON.parse(line);
    if (m.method === 'initialize') {
      event('mcp_initialize');
      if (stage !== 'mcp_wait') send({id:m.id, result:{protocolVersion:m.params.protocolVersion,
        capabilities:{}, serverInfo:{name:'fixture',version:'1'}}});
    } else if (m.method === 'notifications/initialized') event('mcp_ready');
  });
  return;
}
let sid, text, child, pendingPrompt;
const idle = reason => send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'state_update',state:'idle',stopReason:reason,background:[]}}});
process.on('SIGTERM', () => {
  event('term');
  if (child && child.exitCode === null) return child.once('exit', () => process.exit(0));
  if (fs.existsSync(root+'/hold_release')) {
    if (stage === 'sc6') fs.writeFileSync(root+'/holding', String(process.pid));
    setTimeout(() => process.exit(2), 5000).unref(); // Bound the hold even if the test driver dies.
    const timer = setInterval(() => { if (!fs.existsSync(root+'/hold_release')) {clearInterval(timer);process.exit(0)} },10);
  } else process.exit(0);
});
rl.on('close', () => process.exit(0));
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
  if (m.method === 'initialize' && stage === 'session/load') return reply({protocolVersion:1,agentCapabilities:{loadSession:true}});
  if (m.method === 'initialize') return reply({protocolVersion:2,info:{name:'fixture'},capabilities:{session:{
    additionalDirectories:true, mcp:{stdio:['mcp','mcp_wait','sc6'].includes(stage)}
  }}});
  if (m.method === 'session/new' || m.method === 'session/resume') {
    sid = p.sessionId || 'fixture-native-'+process.pid;
    if (stage === 'usage' && m.method === 'session/resume') {
      send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'usage_update',inputTokens:900,outputTokens:800}}});
    }
    if (p.mcpServers?.length) {
      if (stage === 'sc6') fs.writeFileSync(root+'/holding', String(process.pid));
      const [spec] = p.mcpServers;
      if (p.mcpServers.length !== 1 || spec.type !== 'stdio' || spec.name !== 'probe') process.exit(2);
      const env = Object.fromEntries(spec.env.map(({name,value}) => [name,value]));
      child = require('child_process').spawn(spec.command, spec.args, {
        env:{...env,FIXTURE_ROOT:root,FIXTURE_STAGE:stage}, stdio:['pipe','pipe','inherit']
      });
      // A restricted Windows Job may reject spawn or terminate the child before initialize.
      let initialized = false;
      const failed = () => { if (!initialized) process.exit(2); };
      child.once('error', failed);
      child.once('exit', failed);
      child.stdin.once('error', failed);
      const write = msg => child.stdin.write(JSON.stringify({jsonrpc:'2.0',...msg})+'\n');
      require('readline').createInterface({input:child.stdout}).once('line', line => {
        const response = JSON.parse(line);
        if (response.id !== 1 || response.result.protocolVersion !== '2025-06-18') process.exit(2);
        initialized = true;
        write({method:'notifications/initialized'});
        reply({sessionId:sid});
      });
      return write({id:1,method:'initialize',params:{protocolVersion:'2025-06-18',
        capabilities:{},clientInfo:{name:'fixture-acp',version:'1'}}});
    }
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
    if (stage === 'delayed_ack') {
      // Tachikoma emits user_message live, but does not return messageId until after idle.
      const messageId = 'msg-'+process.pid;
      send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'user_message',messageId,content:p.prompt}}});
      send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'agent_message_chunk',messageId:'out',content:{type:'text',text:text === 'A' ? 'HOLD' : 'OK'}}}});
      pendingPrompt = () => reply({messageId});
      if (text === 'B') { idle('end_turn'); pendingPrompt(); }
      return;
    }
    if (stage === 'session/load') return reply({stopReason:'end_turn'});
    if (stage === 'usage' && text === 'A') {
      send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'usage_update',inputTokens:7,outputTokens:2,used:12,size:128}}});
      reply({messageId:'msg-'+process.pid,usage:{outputTokens:3}});
      return idle('end_turn');
    }
    reply({messageId:'msg-'+process.pid});
    if (text === 'permission') return send({id:900,method:'session/request_permission',params:{sessionId:sid,subject:{type:'tool_call',toolCall:{toolCallId:'tool',title:'secret full command',kind:stage === 'sc6' ? 'read' : 'edit',locations:[{path:process.cwd()+'/file'}]}},options:[{optionId:'once',kind:'allow_once',name:'Allow once'},{optionId:'forever',kind:'allow_always',name:'Always'}]}});
    const chunk = value => send({method:'session/update',params:{sessionId:sid,update:{sessionUpdate:'agent_message_chunk',content:{type:'text',text:value}}}});
    if (text === 'tail') {
      const timer = setInterval(() => {
        if (fs.existsSync(root+'/emit_tail')) { clearInterval(timer); chunk('tail'); }
      }, 10);
      return;
    }
    if (text === 'flood') {
      for (let i=0; i<64; i++) chunk('x'.repeat(8192));
      return idle('end_turn');
    }
    if (stage === 'vectors' && text === 'A') {
      const timer = setInterval(() => {
        if (fs.existsSync(root+'/finish_a')) { clearInterval(timer); idle('end_turn'); }
      }, 10);
      timer.unref();
    }
    if (text === 'done') return idle('end_turn');
    chunk('answer');
    return;
  }
  if (m.method === 'session/cancel') {
    idle(process.env.FIXTURE_CANCEL_REASON || 'cancelled');
    return pendingPrompt?.();
  }
  if (m.id !== undefined) reply({});
});
