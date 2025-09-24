package com.fulan.dwd.service;

import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;

public interface IPhysicalService_v2 extends IPhysicalService{
	public PersistPhysicalRecord savePhysical_v2(PhysicalRecord physicalRecord);
}
