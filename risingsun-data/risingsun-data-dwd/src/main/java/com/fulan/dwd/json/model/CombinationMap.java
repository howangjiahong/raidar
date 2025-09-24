package com.fulan.dwd.json.model;


import com.fulan.core.base.model.BaseModel;

/**
 * 	公用字段(重复使用)
 * @author Kim
 */
public class CombinationMap extends BaseModel {

    /**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	/**
     * Default constructor
     */

    private SpecialHandleConfig specialHandle;//特殊处理
    private String alias;				//别名

	public SpecialHandleConfig getSpecialHandle() {
		return specialHandle;
	}
	public void setSpecialHandle(SpecialHandleConfig specialHandle) {
		this.specialHandle = specialHandle;
	}
	public String getAlias() {
		return alias;
	}
	public void setAlias(String alias) {
		this.alias = alias;
	}
}
