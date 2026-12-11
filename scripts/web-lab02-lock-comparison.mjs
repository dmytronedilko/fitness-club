import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
const {Pool}=createRequire(new URL('../backend/package.json',import.meta.url))('pg');
const pool=new Pool({connectionString:process.env.DATABASE_URL,max:16});
const run=randomUUID();
const capacity=16, attempts=96;
try {
  await pool.query(`CREATE TABLE IF NOT EXISTS lab_lock_counts(
    run text,mode text,remaining integer CHECK(remaining>=0),PRIMARY KEY(run,mode))`);
  for (const mode of ['row-lock','conditional-update']) {
    await pool.query('INSERT INTO lab_lock_counts VALUES ($1,$2,$3)',[run,mode,capacity]);
    const start=performance.now();
    const results=await Promise.all(Array.from({length:attempts},async()=>{
      if (mode==='conditional-update') {
        const response=await pool.query(`UPDATE lab_lock_counts SET remaining=remaining-1
          WHERE run=$1 AND mode=$2 AND remaining>0`,[run,mode]);
        return response.rowCount===1;
      }
      const client=await pool.connect();
      try {
        await client.query('BEGIN');
        const {rows:[current]}=await client.query('SELECT remaining FROM lab_lock_counts WHERE run=$1 AND mode=$2 FOR UPDATE',[run,mode]);
        if(current.remaining>0)await client.query('UPDATE lab_lock_counts SET remaining=remaining-1 WHERE run=$1 AND mode=$2',[run,mode]);
        await client.query('COMMIT');
        return current.remaining>0;
      } catch(error) { await client.query('ROLLBACK');throw error; }
      finally { client.release(); }
    }));
    assert.equal(results.filter(Boolean).length,capacity);
    console.log(JSON.stringify({mode,capacity,attempts,accepted:capacity,elapsed_ms:performance.now()-start}));
  }
} finally {
  await pool.query('DELETE FROM lab_lock_counts WHERE run=$1',[run]).catch(()=>{});
  await pool.end();
}
