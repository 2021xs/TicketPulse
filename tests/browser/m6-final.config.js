import { defineConfig } from '@playwright/test';
import { readFileSync, mkdirSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
const root=resolve(dirname(fileURLToPath(import.meta.url)),'../..');
if(!process.env.TICKETPULSE_M6_PROJECT_MARKER)throw Error('Explicit M6 marker required');
const marker=JSON.parse(readFileSync(resolve(root,process.env.TICKETPULSE_M6_PROJECT_MARKER)));
if(!marker.runtime.includes('/.local/m6-final/project-runs/')||marker.api!=='127.0.0.1:18103')throw Error('Owned M6 resources required');
const output=resolve(marker.output,'browser',new Date().toISOString().replace(/[:.]/g,'-'));mkdirSync(output,{recursive:true});
export default defineConfig({testDir:dirname(fileURLToPath(import.meta.url)),testMatch:'m6-final.spec.js',workers:1,fullyParallel:false,retries:0,timeout:30000,expect:{timeout:10000},outputDir:resolve(output,'results'),reporter:[['list'],['json',{outputFile:resolve(output,'report.json')}]],use:{baseURL:'http://'+marker.api,channel:'chrome',headless:true,trace:'off',video:'off',screenshot:'off'}});

