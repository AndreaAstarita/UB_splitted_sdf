/**
 * Module Description
 * 
 * Version    Date            Author           Remarks
 * 1.00       03 Dec 2018     carmine
 *
 */

/**
 * @param {String}
 *            recType Record type internal id
 * @param {Number}
 *            recId Record internal id
 * @returns {Void}
 */
function massUpdate(recType, recId) {
	var transactionId = nlapiLookupField(recType, recId,
			'custrecord_nexil_transaction');
	if (transactionId) {
		var trFields = nlapiLookupField('transaction', transactionId, [
				'custbody_nexil_ep_customerbank',
				'custbody_nexil_ep_vendor_bank',
				'custbody_nexil_numb_vendorbillrefdate',
				'custbody_nexil_numb_vendorbillrefnum' ]);
		var cBank = trFields ? (trFields.custbody_nexil_ep_customerbank ? trFields.custbody_nexil_ep_customerbank
				: '')
				: '';
		var vBank = trFields ? (trFields.custbody_nexil_ep_vendor_bank ? trFields.custbody_nexil_ep_vendor_bank
				: '')
				: '';
		var vRefDate = trFields ? (trFields.custbody_nexil_numb_vendorbillrefdate ? trFields.custbody_nexil_numb_vendorbillrefdate
				: '')
				: '';
		var vRefNum = trFields ? (trFields.custbody_nexil_numb_vendorbillrefnum ? trFields.custbody_nexil_numb_vendorbillrefnum
				: '')
				: '';
		nlapiSubmitField(recType, recId, [
				'custrecord_nexil_ep_duedate_customerbank',
				'custrecord_nexil_ep_duedate_vendorbank',
				'custrecord_nexil_vendor_ref_date',
				'custrecord_nexil_vendor_ref_number' ], [ cBank, vBank,
				vRefDate, vRefNum ])
	}
}
