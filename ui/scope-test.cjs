const assert = require('node:assert/strict')
const src = require('node:fs').readFileSync(__dirname+'/js/api.js').toString('base64')
const storage = {}
global.localStorage = Object.assign(Object.create({
  getItem(k){return this[k] ?? null},
  setItem(k,v){this[k]=v}
}), storage)
let version = 0
async function open(id) {
  global.fetch = async () => ({json:async()=>({id})})
  return import('data:text/javascript;base64,'+src+'#'+(++version))
}
async function test(){
  const original = (await open('deployment-A')).createRequest('A01')
  assert.equal(original.status,'unknown')
  const next = await open('recreated-B')
  assert.deepEqual(next.recent(),[])
  assert.notEqual(next.createRequest('A02').payload.client_id, original.payload.client_id)
  assert.deepEqual((await open('deployment-A')).recent(),[original])
  console.log('PASS module reload, exact pending payload, independent client and scope after reset')
}
test().catch(e=>{console.error(e);process.exitCode=1})
