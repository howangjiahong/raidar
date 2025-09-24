package com.fulan.dws.service;

import com.fulan.dwd.model.PhysicalRecord;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/31 15:28
 * @Description:
 * @Version: 1.0
 */
public interface DwsProcessService {
    void dwsDataProcess(List<PhysicalRecord> PhysicalRecordList);
}
