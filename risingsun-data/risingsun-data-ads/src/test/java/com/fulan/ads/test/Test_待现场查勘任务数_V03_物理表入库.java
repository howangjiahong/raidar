package com.fulan.ads.test;

import java.util.Set;

import org.junit.Test;

import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_待现场查勘任务数_V03_物理表入库 extends OdsTestBase{
	@Test
	public void test_组合字段(){
		/**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * 准备数据主键
         */
        String tableName="T_EDF_TASK";
        
		IPhysicalFallbackService physicalFallbackService=physicalFallbackService=new PhysicalFallbackServiceImpl();
		Set<String> physicalKeys=physicalFallbackService.getKeyFields(sysCode, "T_EDF_TASK");
		for(String colName:physicalKeys){
			System.out.println(colName);
		}
	}
	
	@Test
	public void test_CLAIM_DWD_RP_WAITING_DETAIL_入库(){
		/**
		 * CLMBUSI.PRPLREGIST
		 * CLMBUSI.MAX_T_EDF_TASK
		 * 
		 */
	}
}
