SET threads=1;
SELECT 'large_set',row_group_id,segment_id,start,count,compression FROM pragma_storage_info('large_set') WHERE column_name='s' AND segment_type='VARCHAR' ORDER BY start;
SELECT 'large_set','hot',count(*),count(DISTINCT s),min(length(s)),max(length(s)),count(*)-count(s),sum(instr(s,'77')) FROM large_set WHERE hot=1;
SELECT 'large_set','wide',count(*),count(DISTINCT s),min(length(s)),max(length(s)),count(*)-count(s),sum(instr(s,'77')) FROM large_set WHERE wide=1;
SELECT 'small_set',row_group_id,segment_id,start,count,compression FROM pragma_storage_info('small_set') WHERE column_name='s' AND segment_type='VARCHAR' ORDER BY start;
SELECT 'small_set','hot',count(*),count(DISTINCT s),min(length(s)),max(length(s)),count(*)-count(s),sum(instr(s,'77')) FROM small_set WHERE hot=1;
SELECT 'small_set','wide',count(*),count(DISTINCT s),min(length(s)),max(length(s)),count(*)-count(s),sum(instr(s,'77')) FROM small_set WHERE wide=1;
