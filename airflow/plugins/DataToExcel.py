from airflow.hooks.mysql_hook import MySqlHook
from airflow.models import BaseOperator
from airflow.hooks.postgres_hook import PostgresHook
from airflow.hooks.hive_hooks import HiveServer2Hook
from airflow.utils.decorators import apply_defaults
from airflow.plugins_manager import AirflowPlugin
# from airflow.utils.dingbot import dingbot_msg_sender
import xlwt, xlrd
import os, contextlib, sys
from xlutils.copy import copy
import pandas as pd


class DataToExcelTransfer(BaseOperator):
    ''' 从源转换数据到Excel '''

    template_fields = ('sql', 'filepath', 'ds')
    template_ext = ('.sql',)
    ui_color = '#e5fff8'

    @apply_defaults
    def __init__(
            self,
            sql,
            conn_id,
            conn_type,
            filepath,
            sheet_name='data',
            ds='{{ ds_nodash }}',
            database=None,
            parameters=None,
            *args, **kwargs):
        super(DataToExcelTransfer, self).__init__(*args, **kwargs)
        self.sql = sql
        self.conn_id = conn_id
        self.conn_type = conn_type
        self.filepath = filepath
        self.sheet_name = sheet_name
        self.ds = ds
        self.database = database
        self.parameters = parameters
        self.hook = None

    def get_hook(self):
        self.filepath = self.filepath.split('.')[0] + '_' + self.ds + '.' + self.filepath.split('.')[1]
        if self.conn_type == 'mysql':
            self.hook = MySqlHook(mysql_conn_id=self.conn_id, schema=self.database, charset="utf8")
        elif self.conn_type == 'hive':
            self.hook = HiveServer2Hook(hiveserver2_conn_id=self.conn_id)
        else:
            raise AirflowException("未知连接类型")

    @classmethod
    def setExcelStyle(cls):  # 设置EXCLE样式
        # 设置单元格的对齐方式
        alignment = xlwt.Alignment()
        alignment.horz = xlwt.Alignment.HORZ_CENTER
        alignment.vert = xlwt.Alignment.VERT_CENTER
        # 设置边框
        borders = xlwt.Borders()
        borders.left = 1
        borders.right = 1
        borders.top = 1
        borders.bottom = 1
        # 设置单元格的对齐方式
        alignment1 = xlwt.Alignment()
        alignment1.horz = xlwt.Alignment.HORZ_LEFT
        alignment1.vert = xlwt.Alignment.VERT_CENTER
        # font1为 宋体 加粗 11号 居中对齐
        font1 = xlwt.Font()
        font1.name = 'Arial'
        font1.bold = True
        font1.height = 0x00DC  # 字体大小为十六进制转为十进制 除以20 0x00DC=220
        style1 = xlwt.XFStyle()  # create the style
        style1.font = font1
        style1.alignment = alignment
        style1.borders = borders
        # font2为 宋体 11号 居中对齐
        font2 = xlwt.Font()
        font2.name = 'Arial'
        font2.bold = False
        font2.height = 0x00DC  # 字体大小为十六进制转为十进制 除以30 0x00DC=220
        style2 = xlwt.XFStyle()  # create the style
        style2.font = font2
        style2.alignment = alignment  # 设置对齐方式
        style2.borders = borders
        # font3为 宋体 11号 左对齐
        style3 = xlwt.XFStyle()  # create the style
        style3.font = font2
        style3.alignment = alignment1  # 设置对齐方式
        style3.borders = borders
        return (style1, style2, style3)

    @classmethod
    def len_byte(self, value, **kwargs):  # 获取列值的长度
        length = len(str(value))
        utf8_length = len(str(value).encode('utf-8'))
        length = (utf8_length - length) / 2 + length
        return int(length)

    def col_widths(self, result, fields, **kwargs):  ##获取栏位宽度
        width, width01, width02 = ([] for i in range(3))
        for k in range(len(fields)):
            width01.append(self.len_byte(fields[k][0]))
        if len(result) > 0:
            for i in range(len(result)):
                for j in range(len(result[i])):
                    if i == 0:
                        width02.append(self.len_byte(result[i][j]))
                    else:
                        if width02[j] < self.len_byte(str(result[i][j])):
                            width02[j] = self.len_byte(result[i][j])
            for f in range(len(width02)):
                if width02[f] >= width01[f]:
                    width.append(width02[f])
                else:
                    width.append(width01[f])
        else:
            width = width01
        # print(width,width01,width02)
        return width

    def write_excel(self, sheet, fields, result, col_width, style, **kwargs):  ## 数据写入Excel
        for k in range(len(col_width)):
            sheet.col(k).width = 256 * (col_width[k] + 2)  # 设置每列的宽度
        for field in range(0, len(fields)):
            sheet.write(0, field, fields[field][0], style[0])  # 插入表头
        if len(result) > 0:
            for row in range(1, len(result) + 1):
                for col in range(0, len(fields)):
                    sheet.write(row, col, u'%s' % result[row - 1][col], style[1])  # 插入结果集
        else:
            pass

    #      print(self.task_id,self.dag_id)
    #            dingbot_msg_sender([13670292043],'WARNING','# 查询数据为零 \n DagId: %s \n TaskId: %s'%(self.dag_id,self.task_id))
    def write_csv(self, result, fields):
        result_list = []
        for each in result:
            result_list.append(list(each))
        df = pd.DataFrame(result_list, columns=fields)
        if os.path.exists(self.filepath) == True:
            os.remove(self.filepath)
        df.to_csv(self.filepath, index=None, encoding='utf_8_sig')

    def execute(self, context):
        self.get_hook()
        with contextlib.closing(self.hook.get_conn()) as conn, contextlib.closing(conn.cursor()) as cursor:
            cursor.execute(self.sql)
            result = cursor.fetchall()
            self.log.info("The total query result :%s", len(result))
            fields = cursor.description
            field_list = [c[0] for c in cursor.description]
            self.log.info("The query column fields:%s", field_list)
            if len(result) > 60000 or self.filepath.endswith('.csv'):
                print("正在导出csv格式文件...")
                self.write_csv(result, field_list)
            #               raise AirflowException("数据量超出导出范围")
            elif self.filepath.endswith('.xlsx'):
                pd.read_sql(self.sql, self.hook.get_conn()).to_excel(self.filepath, index=False, sheet_name=self.sheet_name)

            # 确定栏位宽
            else:
                col_width = self.col_widths(result, fields)
                self.log.info("column width: %s", col_width)
                # 确定EXCLE行样式
                excle_style = []
                excle_style.append(self.setExcelStyle()[0])
                excle_style.append(self.setExcelStyle()[1])
                # 判断文件是否存在
                if os.path.exists(self.filepath) == False:
                    workbook = xlwt.Workbook(encoding='utf-8')
                    # for i in range(cursor.rowcount%50000+1): [i*50000:(i+1)*50000]
                    sheet = workbook.add_sheet(self.sheet_name, cell_overwrite_ok=True)
                    self.write_excel(sheet, fields, result, col_width, excle_style)
                    workbook.save(self.filepath)
                else:
                    self.log.info("The Excel already exists:%s!", self.filepath)
                    readExcel_old = xlrd.open_workbook(self.filepath, formatting_info=True)  # 查看文件并copy到新文件中
                    sheetNames = readExcel_old.sheet_names()
                    readExcel_new = copy(readExcel_old)
                    self.log.info("The excel sheetNames :%s", sheetNames)
                    # 判断sheet是否存在
                    if self.sheet_name not in sheetNames:
                        sheet = readExcel_new.add_sheet(self.sheet_name, cell_overwrite_ok=True)  # 添加sheet
                        self.write_excel(sheet, fields, result, col_width, excle_style)
                        readExcel_new.save(self.filepath)
                    else:
                        sheet = readExcel_new.get_sheet(self.sheet_name)  # 获取sheet名称
                        self.write_excel(sheet, fields, result, col_width, excle_style)
                        readExcel_new.save(self.filepath)
        self.log.info("Done.")


# Defining the plugin class
class DataTransfer(AirflowPlugin):
    name = 'datatransfer'
    operators = [DataToExcelTransfer]
