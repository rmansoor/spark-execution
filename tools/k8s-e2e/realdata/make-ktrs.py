#!/usr/bin/env python3
"""Writes the real-data test transformations (NYC taxi trips on S3 and Postgres) into the given folder.
Connection details are Kettle variables (S3_TRIPS, S3_RESULTS, PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD), set in
kettle.properties, so no credential is stored in a .ktr."""
import sys, os

out = sys.argv[1] if len(sys.argv) > 1 else '.'

def step(name, typ, body, x, y=100):
    return f'''  <step>
    <name>{name}</name>
    <type>{typ}</type>
    <description/>
    <distribute>Y</distribute>
    <custom_distribution/>
    <copies>1</copies>
    <partitioning><method>none</method><schema_name/></partitioning>
{body}
    <cluster_schema/>
    <remotesteps><input></input><output></output></remotesteps>
    <GUI><xloc>{x}</xloc><yloc>{y}</yloc><draw>Y</draw></GUI>
  </step>
'''

TRIP_FIELDS = [('vendor_id', 'Integer', '#'), ('pickup_time', 'String', ''), ('passenger_count', 'Integer', '#'),
               ('trip_distance', 'Number', '#.#'), ('pu_location_id', 'Integer', '#'), ('do_location_id', 'Integer', '#'),
               ('payment_type', 'Integer', '#'), ('fare_amount', 'Number', '#.#'), ('tip_amount', 'Number', '#.#'),
               ('total_amount', 'Number', '#.#')]

def csv_input(path, mask):
    fields = ''.join(f'''<field><name>{n}</name><type>{t}</type><format>{f}</format><currency/><decimal>.</decimal><group/>
      <nullif/><ifnull/><position>-1</position><length>-1</length><precision>-1</precision><trim_type>none</trim_type><repeat>N</repeat></field>
''' for n, t, f in TRIP_FIELDS)
    return f'''    <accept_filenames>N</accept_filenames><passing_through_fields>N</passing_through_fields><accept_field/><accept_stepname/>
    <separator>,</separator><enclosure>"</enclosure><enclosure_breaks>N</enclosure_breaks><escapechar/>
    <header>Y</header><nr_headerlines>1</nr_headerlines><footer>N</footer><nr_footerlines>1</nr_footerlines>
    <line_wrapped>N</line_wrapped><nr_wraps>1</nr_wraps><layout_paged>N</layout_paged><nr_lines_per_page>80</nr_lines_per_page>
    <nr_lines_doc_header>0</nr_lines_doc_header><noempty>Y</noempty><include>N</include><include_field/><rownum>N</rownum>
    <rownumByFile>N</rownumByFile><rownum_field/><format>Unix</format><encoding>UTF-8</encoding><length/>
    <add_to_result_filenames>N</add_to_result_filenames>
    <file><name>{path}</name><filemask>{mask}</filemask><exclude_filemask/><file_required>Y</file_required>
      <include_subfolders>N</include_subfolders><type>CSV</type><compression>None</compression></file>
    <filters></filters>
    <fields>
{fields}    </fields>
    <limit>0</limit><error_ignored>N</error_ignored><skip_bad_files>N</skip_bad_files><file_error_field/><file_error_message_field/>
    <error_line_skipped>N</error_line_skipped><error_count_field/><error_fields_field/><error_text_field/>
    <bad_line_files_destination_directory/><bad_line_files_extension>warning</bad_line_files_extension>
    <error_line_files_destination_directory/><error_line_files_extension>error</error_line_files_extension>
    <line_number_files_destination_directory/><line_number_files_extension>line</line_number_files_extension>
    <date_format_lenient>Y</date_format_lenient><date_format_locale>en_US</date_format_locale>'''

def csv_file_input(path, rownum_field=''):
    fields = ''.join(f'<field><name>{n}</name><type>{t}</type><format>{f}</format><currency/><decimal>.</decimal><group/>'
                     f'<length>-1</length><precision>-1</precision><trim_type>none</trim_type></field>' for n, t, f in TRIP_FIELDS)
    rn = f'<rownum_field>{rownum_field}</rownum_field>' if rownum_field else '<rownum_field/>'
    return f'''    <filename>{path}</filename><filename_field/>{rn}<include_filename>N</include_filename>
    <separator>,</separator><enclosure>"</enclosure><header>Y</header><buffer_size>50000</buffer_size>
    <lazy_conversion>N</lazy_conversion><add_filename_result>N</add_filename_result><parallel>N</parallel>
    <newline_possible>N</newline_possible><encoding>UTF-8</encoding>
    <fields>{fields}</fields>'''

def num_cond(field, op, value, operator=None):
    opx = f'<operator>{operator}</operator>' if operator else ''
    return f'''<condition><negated>N</negated>{opx}<leftvalue>{field}</leftvalue><function>{op}</function><rightvalue/>
        <value><name>constant</name><type>Number</type><text>{value}</text><length>-1</length><precision>-1</precision><isnull>N</isnull><mask/></value></condition>'''

def valid_trips_filter(true_to):
    return f'''    <send_true_to>{true_to}</send_true_to><send_false_to/>
    <compare><condition><negated>N</negated><conditions>
      {num_cond('fare_amount', '&gt;', 0)}
      {num_cond('trip_distance', '&gt;', 0, 'AND')}
    </conditions></condition></compare>'''

def group_by(group, aggs):
    g = ''.join(f'<field><name>{n}</name></field>' for n in group)
    a = ''.join(f'<field><aggregate>{n}</aggregate><subject>{s}</subject><type>{t}</type><valuefield/></field>' for n, s, t in aggs)
    return f'    <give_back_row>N</give_back_row>\n    <group>{g}</group>\n    <fields>{a}</fields>'

def sort(field):
    return f'''    <directory>%%java.io.tmpdir%%</directory><prefix>out</prefix><sort_size>1000000</sort_size><free_memory/>
    <compress>N</compress><compress_variable/><unique_rows>N</unique_rows>
    <fields><field><name>{field}</name><ascending>Y</ascending><case_sensitive>N</case_sensitive><collator_enabled>N</collator_enabled><collator_strength>0</collator_strength><presorted>N</presorted></field></fields>'''

def text_output(path):
    return f'''    <separator>,</separator><enclosure>"</enclosure><enclosure_forced>N</enclosure_forced><enclosure_fix_disabled>N</enclosure_fix_disabled>
    <header>Y</header><footer>N</footer><format>UNIX</format><compression>None</compression><encoding>UTF-8</encoding>
    <endedLine/><fileNameInField>N</fileNameInField><fileNameField/><create_parent_folder>Y</create_parent_folder>
    <file><name>{path}</name><servlet_output>N</servlet_output><do_not_open_new_file_init>N</do_not_open_new_file_init>
      <extention>csv</extention><append>N</append><split>N</split><haspartno>N</haspartno><add_date>N</add_date><add_time>N</add_time>
      <SpecifyFormat>N</SpecifyFormat><date_time_format/><add_to_result_filenames>N</add_to_result_filenames><pad>N</pad><fast_dump>N</fast_dump><splitevery>0</splitevery></file>
    <fields/>'''

def table_input(sql):
    return f'''    <connection>taxi_pg</connection><sql>{sql}</sql><limit>0</limit><lookup/><execute_each_row>N</execute_each_row>
    <variables_active>N</variables_active><lazy_conversion_active>N</lazy_conversion_active>'''

def table_output(table, cols):
    f = ''.join(f'<field><column_name>{c}</column_name><stream_name>{c}</stream_name></field>' for c in cols)
    return f'''    <connection>taxi_pg</connection><schema/><table>{table}</table><commit>10000</commit><truncate>Y</truncate>
    <ignore_errors>N</ignore_errors><use_batch>Y</use_batch><specify_fields>Y</specify_fields><partitioning_enabled>N</partitioning_enabled>
    <partitioning_field/><partitioning_daily>N</partitioning_daily><partitioning_monthly>Y</partitioning_monthly>
    <tablename_in_field>N</tablename_in_field><tablename_field/><tablename_in_table>Y</tablename_in_table><return_keys>N</return_keys>
    <return_field/><fields>{f}</fields>'''

def stream_lookup(source, keys, values):
    k = ''.join(f'<key><name>{a}</name><field>{b}</field></key>' for a, b in keys)
    v = ''.join(f'<value><name>{n}</name><rename>{n}</rename><default/><type>{t}</type></value>' for n, t in values)
    return f'''    <from>{source}</from><input_sorted>N</input_sorted><preserve_memory>Y</preserve_memory><sorted_list>N</sorted_list>
    <integer_pair>N</integer_pair><lookup>{k}{v}</lookup>'''

CONNECTION = '''  <connection>
    <name>taxi_pg</name><server>${PG_HOST}</server><type>POSTGRESQL</type><access>Native</access><database>${PG_DB}</database>
    <port>${PG_PORT}</port><username>${PG_USER}</username><password>${PG_PASSWORD}</password>
    <servername/><data_tablespace/><index_tablespace/>
    <attributes><attribute><code>PORT_NUMBER</code><attribute>${PG_PORT}</attribute></attribute></attributes>
  </connection>
'''

def trans(name, desc, hops, steps, conn=False):
    h = ''.join(f'<hop><from>{a}</from><to>{b}</to><enabled>Y</enabled></hop>' for a, b in hops)
    return f'''<?xml version="1.0" encoding="UTF-8"?>
<transformation>
  <info><name>{name}</name><description>{desc}</description><trans_version/><trans_type>Normal</trans_type><directory>/</directory>
    <parameters></parameters><log></log><size_rowset>10000</size_rowset><sleep_time_empty>50</sleep_time_empty><sleep_time_full>50</sleep_time_full>
    <unique_connections>N</unique_connections><feedback_shown>Y</feedback_shown><feedback_size>50000</feedback_size>
    <using_thread_priorities>Y</using_thread_priorities><shared_objects_file/><capture_step_performance>N</capture_step_performance>
    <step_performance_capturing_delay>1000</step_performance_capturing_delay><step_performance_capturing_size_limit>100</step_performance_capturing_size_limit>
    <dependencies></dependencies><partitionschemas></partitionschemas><slaveservers></slaveservers><clusterschemas></clusterschemas>
    <created_user>-</created_user><modified_user>-</modified_user><key_for_session_key/><is_key_private>N</is_key_private>
  </info>
  <notepads></notepads>
{CONNECTION if conn else ''}  <order>{h}</order>
{''.join(steps)}  <step_error_handling></step_error_handling>
  <slave-step-copy-partition-distribution></slave-step-copy-partition-distribution>
  <slave_transformation>N</slave_transformation>
</transformation>
'''

files = {
  'taxi-s3-summary.ktr': trans('taxi-s3-summary', 'NYC taxi trips from S3, summary by payment type back to S3',
    [('Trips', 'Valid trips'), ('Valid trips', 'By payment type'), ('By payment type', 'Sort'), ('Sort', 'Summary')],
    [step('Trips', 'TextFileInput', csv_input('${S3_TRIPS}', '.*\\.csv'), 100),
     step('Valid trips', 'FilterRows', valid_trips_filter('By payment type'), 250),
     step('By payment type', 'MemoryGroupBy', group_by(['payment_type'], [('trips', 'fare_amount', 'COUNT_ANY'),
        ('fare_total', 'fare_amount', 'SUM'), ('tip_avg', 'tip_amount', 'AVERAGE'), ('distance_avg', 'trip_distance', 'AVERAGE')]), 400),
     step('Sort', 'SortRows', sort('payment_type'), 550),
     step('Summary', 'TextFileOutput', text_output('${S3_RESULTS}/payment-summary'), 700)]),
  'taxi-pg-borough.ktr': trans('taxi-pg-borough', 'NYC taxi trips from S3 joined to zones from Postgres, by borough into Postgres',
    [('Trips', 'Valid trips'), ('Valid trips', 'Pickup borough'), ('Zones', 'Pickup borough'), ('Pickup borough', 'By borough'),
     ('By borough', 'Borough summary')],
    [step('Trips', 'TextFileInput', csv_input('${S3_TRIPS}', '.*\\.csv'), 100),
     step('Valid trips', 'FilterRows', valid_trips_filter('Pickup borough'), 250),
     step('Zones', 'TableInput', table_input('SELECT location_id, borough FROM zones'), 250, 250),
     step('Pickup borough', 'StreamLookup', stream_lookup('Zones', [('pu_location_id', 'location_id')], [('borough', 'String')]), 400),
     step('By borough', 'MemoryGroupBy', group_by(['borough'], [('trips', 'fare_amount', 'COUNT_ANY'),
        ('revenue', 'total_amount', 'SUM'), ('tip_avg', 'tip_amount', 'AVERAGE')]), 550),
     step('Borough summary', 'TableOutput', table_output('borough_summary', ['borough', 'trips', 'revenue', 'tip_avg']), 700)], conn=True),
  'taxi-pg-load.ktr': trans('taxi-pg-load', 'January NYC taxi trips from S3 into Postgres (JDBC write volume)',
    [('Trips', 'Trips table')],
    [step('Trips', 'TextFileInput', csv_input('${S3_TRIPS}/trips-2024-01.csv', ''), 100),
     step('Trips table', 'TableOutput', table_output('trips_jan', [n for n, _, _ in TRIP_FIELDS]), 300)], conn=True),
}
# CWDI-322 benchmark: CSV file input on one month (3.58 million trips), from a local file (CSV_TRIPS) so both paths
# read it the same way. The generic variant adds a row number field,
# an option the native operation declines, so the step runs the old way (rows collected on the driver).
for variant, rownum in (('native', ''), ('generic', 'n')):
    files[f'taxi-csv-{variant}.ktr'] = trans(f'taxi-csv-{variant}', f'CSV file input benchmark ({variant} path)',
      [('Trips', 'Valid trips'), ('Valid trips', 'By payment type'), ('By payment type', 'Summary')],
      [step('Trips', 'CsvInput', csv_file_input('${CSV_TRIPS}', rownum), 100),
       step('Valid trips', 'FilterRows', valid_trips_filter('By payment type'), 250),
       step('By payment type', 'MemoryGroupBy', group_by(['payment_type'], [('trips', 'fare_amount', 'COUNT_ANY'),
          ('fare_total', 'fare_amount', 'SUM')]), 400),
       step('Summary', 'TextFileOutput', text_output(f'${{S3_RESULTS}}/csv-{variant}'), 550)])
os.makedirs(out, exist_ok=True)
for name, xml in files.items():
    open(os.path.join(out, name), 'w').write(xml)
    print('wrote', os.path.join(out, name))
