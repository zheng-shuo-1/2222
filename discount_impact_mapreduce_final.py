#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MapReduce程序：优惠券折扣力度对使用行为影响统计
最终完整版本 - 包含完整异常处理、数据清洗和统计逻辑
输入：ccf_offline_stage1_train.csv（标准输入）
输出：标准输出（格式：<折扣率区间>\t使用率:xx.x%,平均使用间隔:x.x天）
"""

import sys
import csv
from collections import defaultdict
from datetime import datetime
import traceback

def parse_discount_rate(discount_str):
    """解析Discount_rate字段，计算实际折扣率（百分比，保留1位小数）"""
    if not discount_str or str(discount_str).lower() in ['nan', 'null', '']:
        return None
    
    discount_str = str(discount_str).strip()
    
    # 处理满减型格式（如"300:20"）
    if ':' in discount_str:
        try:
            full_amount, reduce_amount = discount_str.split(':', 1)
            full = float(full_amount)
            reduce = float(reduce_amount)
            
            if full <= 0 or reduce <= 0 or full <= reduce:
                return None
            
            discount_rate = ((full - reduce) / full) * 100
            return round(discount_rate, 1)
        
        except (ValueError, IndexError, TypeError):
            return None
    
    # 处理折扣型格式（如"0.9"）
    else:
        try:
            rate = float(discount_str)
            if 0 < rate < 1:
                return round(rate * 100, 1)
            else:
                return None
        
        except (ValueError, TypeError):
            return None

def get_discount_interval(discount_rate):
    """将折扣率划分到固定区间（每5%一个区间）"""
    if discount_rate is None:
        return "无效折扣"
    
    if discount_rate < 80.0:
        return "80.0%以下"
    elif 80.0 <= discount_rate < 85.0:
        return "80.0%-85.0%"
    elif 85.0 <= discount_rate < 90.0:
        return "85.0%-90.0%"
    elif 90.0 <= discount_rate < 95.0:
        return "90.0%-95.0%"
    else:  # >=95.0%
        return "95.0%以上"

def calculate_date_interval(receive_date_str, use_date_str):
    """计算领取日期到使用日期的间隔（天数）"""
    def str_to_date(date_str):
        try:
            date_str = str(int(float(date_str))).strip()
            return datetime.strptime(date_str, "%Y%m%d")
        except (ValueError, TypeError, IndexError):
            return None
    
    receive_date = str_to_date(receive_date_str)
    use_date = str_to_date(use_date_str)
    
    if receive_date and use_date and use_date >= receive_date:
        interval = (use_date - receive_date).days
        return interval if interval >= 0 else None
    else:
        return None

def mapper():
    """Mapper阶段：数据清洗与键值分发"""
    try:
        reader = csv.reader(sys.stdin, delimiter=',', quotechar='"')
        header = [col.strip() for col in next(reader)]
        
        # 检查必要字段
        required_fields = ['Coupon_id', 'Discount_rate', 'Date_received', 'Date']
        missing_fields = [f for f in required_fields if f not in header]
        if missing_fields:
            print(f"[ERROR][Mapper] 缺少必要字段：{','.join(missing_fields)}", file=sys.stderr)
            sys.exit(1)
        
        # 获取字段索引
        coupon_idx = header.index('Coupon_id')
        discount_idx = header.index('Discount_rate')
        receive_idx = header.index('Date_received')
        use_idx = header.index('Date')
        
        line_num = 2
        for row in reader:
            try:
                # 提取核心字段
                coupon_id = row[coupon_idx].strip()
                discount_str = row[discount_idx].strip()
                receive_date = row[receive_idx].strip()
                use_date = row[use_idx].strip()
                
                # 过滤无效记录
                if not coupon_id or str(coupon_id).lower() in ['nan', 'null']:
                    line_num += 1
                    continue
                if not receive_date or str(receive_date).lower() in ['nan', 'null']:
                    line_num += 1
                    continue
                
                # 解析折扣率和区间
                discount_rate = parse_discount_rate(discount_str)
                discount_interval = get_discount_interval(discount_rate)
                
                if discount_interval == "无效折扣":
                    print(f"[WARN][Mapper] 第{line_num}行：无效折扣格式 '{discount_str}'", file=sys.stderr)
                    line_num += 1
                    continue
                
                # 判断使用状态和计算间隔
                use_status = 0
                use_interval = 0
                
                if use_date and str(use_date).lower() not in ['nan', 'null']:
                    interval_days = calculate_date_interval(receive_date, use_date)
                    if interval_days is not None:
                        use_status = 1
                        use_interval = interval_days
                
                # 输出键值对
                print(f"{discount_interval}\t{coupon_id}\t{use_status},{use_interval}")
                line_num += 1
            
            except Exception as e:
                error_msg = traceback.format_exc()
                print(f"[ERROR][Mapper] 第{line_num}行处理失败：{str(e)}\n{error_msg}", file=sys.stderr)
                line_num += 1
                continue
    
    except Exception as e:
        error_msg = traceback.format_exc()
        print(f"[FATAL][Mapper] 初始化失败：{str(e)}\n{error_msg}", file=sys.stderr)
        sys.exit(1)

def reducer():
    """Reducer阶段：聚合统计与结果生成"""
    try:
        # 数据存储结构：{折扣区间: {Coupon_id: {use_status, use_interval}}}
        discount_data = defaultdict(lambda: defaultdict(dict))
        
        # 读取Mapper输出数据
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            
            try:
                parts = line.split('\t', maxsplit=2)
                if len(parts) != 3:
                    print(f"[WARN][Reducer] 输入格式异常：{line}", file=sys.stderr)
                    continue
                
                discount_interval = parts[0].strip()
                coupon_id = parts[1].strip()
                status_interval = parts[2].strip()
                
                use_status, use_interval = status_interval.split(',', 1)
                use_status = int(use_status.strip())
                use_interval = int(use_interval.strip())
                
                # 按Coupon_id去重
                if coupon_id not in discount_data[discount_interval]:
                    discount_data[discount_interval][coupon_id] = {
                        'status': use_status,
                        'interval': use_interval
                    }
                else:
                    # 已有记录，仅更新为已使用状态
                    if use_status == 1 and discount_data[discount_interval][coupon_id]['status'] == 0:
                        discount_data[discount_interval][coupon_id]['status'] = 1
                        discount_data[discount_interval][coupon_id]['interval'] = use_interval
            
            except Exception as e:
                error_msg = traceback.format_exc()
                print(f"[ERROR][Reducer] 处理行失败：{str(e)}\n{error_msg}\n行内容：{line}", file=sys.stderr)
                continue
        
        # 定义区间输出顺序
        interval_order = [
            "80.0%以下", "80.0%-85.0%", "85.0%-90.0%", 
            "90.0%-95.0%", "95.0%以上"
        ]
        
        # 计算并输出每个区间的统计结果
        for interval in interval_order:
            if interval not in discount_data:
                print(f"{interval}\t使用率:0.0%,平均使用间隔:0.0天")
                continue
            
            # 统计指标
            coupon_records = discount_data[interval].values()
            total_coupons = len(coupon_records)
            used_coupons = 0
            total_interval = 0
            
            for record in coupon_records:
                if record['status'] == 1:
                    used_coupons += 1
                    total_interval += record['interval']
            
            # 计算核心指标
            usage_rate = (used_coupons / total_coupons) * 100 if total_coupons > 0 else 0.0
            avg_interval = (total_interval / used_coupons) if used_coupons > 0 else 0.0
            
            # 格式化输出
            print(f"{interval}\t使用率:{round(usage_rate, 1)}%,平均使用间隔:{round(avg_interval, 1)}天")
        
        # 输出统计摘要
        total_valid_intervals = len([i for i in interval_order if i in discount_data])
        total_unique_coupons = sum(len(v) for v in discount_data.values())
        print(f"[INFO][Reducer] 统计完成 - 有效区间数：{total_valid_intervals}，唯一优惠券数：{total_unique_coupons}", file=sys.stderr)
    
    except Exception as e:
        error_msg = traceback.format_exc()
        print(f"[FATAL][Reducer] 运行失败：{str(e)}\n{error_msg}", file=sys.stderr)
        sys.exit(1)

def main():
    """主函数：解析运行模式"""
    if len(sys.argv) != 2:
        print(f"用法：python {sys.argv[0]} [mapper|reducer]", file=sys.stderr)
        print("示例：cat data.csv | python this.py mapper | sort | python this.py reducer > result.txt", file=sys.stderr)
        sys.exit(1)
    
    mode = sys.argv[1].lower()
    if mode == 'mapper':
        print("[INFO] 启动Mapper阶段...", file=sys.stderr)
        mapper()
        print("[INFO] Mapper阶段完成", file=sys.stderr)
    elif mode == 'reducer':
        print("[INFO] 启动Reducer阶段...", file=sys.stderr)
        reducer()
        print("[INFO] Reducer阶段完成", file=sys.stderr)
    else:
        print(f"[ERROR] 无效模式：{mode}，仅支持'mapper'或'reducer'", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
