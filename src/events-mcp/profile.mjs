import {createDiagnostics} from './diagnostics.mjs';
import {createCoverage} from './coverage-gaps.mjs';
import {createHistory} from './operational-history.mjs';

export function createProfile(catalog,{validReaderReason}={}){
  const diagnostics=createDiagnostics(catalog);
  return Object.freeze({diagnostics,coverage:createCoverage(catalog),
    history:createHistory(catalog,diagnostics,validReaderReason)});
}
