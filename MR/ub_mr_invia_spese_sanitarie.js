/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 */
define(['N/search', 'N/compress', 'N/file', 'N/https', 'N/log', 'N/runtime', 'N/encode','./../../BUNDLES/SAVED_SEARCH/SS_MODULE_V5', 'N/xml'],
    /**
     * @param {log} log
     * @param {runtime} runtime
     */
    (search, compress, file, https, log, runtime, encode, SS_MODULE, xml) => {

        
        function escapeXml(unsafe) {
            return unsafe
                .replace(/&/g, "&amp;")
                .replace(/</g, "&lt;")
                .replace(/>/g, "&gt;")
                .replace(/"/g, "&quot;")
                .replace(/'/g, "&apos;");
        }
        function checkListFields(ssResults) {
            return (ssResults.value[0] ? escapeXml(ssResults.value[0].text) : '')
        }

        function findFolder(folderName, folderParentName) {
            var customFilters = [];
            customFilters.push(["name", "is", folderName]);
            customFilters.push("AND");
            customFilters.push([
                "parent",
                "anyof",
                folderParentName ? folderParentName : "@NONE@",
            ]);
            var folderSearchObj = search.create({
                type: "folder",
                filters: customFilters,
                columns: ["internalid"],
            });
            var searchResultCount = folderSearchObj.runPaged().count;
            var folderId;
            if (searchResultCount >= 1) {
                folderSearchObj.run().each(function (result) {
                    folderId = result.getValue({
                        name: "internalid",
                    });
                    return false;
                });
            } else {
                return null;
            }
            return folderId;
        }
        
        /**
         * Defines the function that is executed at the beginning of the map/reduce process and generates the input data.
         * @param {Object} inputContext
         * @param {boolean} inputContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {Object} inputContext.ObjectRef - Object that references the input data
         * @typedef {Object} ObjectRef
         * @property {string|number} ObjectRef.id - Internal ID of the record instance that contains the input data
         * @property {string} ObjectRef.type - Type of the record instance that contains the input data
         * @returns {Array|Object|Search|ObjectRef|File|Query} The input data to use in the map/reduce process
         * @since 2015.2
         */

        const getInputData = (inputContext) => {
            log.debug('runtime: ' + runtime);
            var ss_spese_TS;
            ss_spese_TS = runtime.getCurrentScript().getParameter({
                    name: 'custscriptcustscript_ss_ts'
                });
            log.debug('Script parameter ss: ' + ss_spese_TS);
            return SS_MODULE.ssResults(ss_spese_TS, []);
        };

        /**
         * Defines the function that is executed when the map entry point is triggered. This entry point is triggered automatically
         * when the associated getInputData stage is complete. This function is applied to each key-value pair in the provided
         * context.
         * @param {Object} mapContext - Data collection containing the key-value pairs to process in the map stage. This parameter
         *     is provided automatically based on the results of the getInputData stage.
         * @param {Iterator} mapContext.errors - Serialized errors that were thrown during previous attempts to execute the map
         *     function on the current key-value pair
         * @param {number} mapContext.executionNo - Number of times the map function has been executed on the current key-value
         *     pair
         * @param {boolean} mapContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {string} mapContext.key - Key to be processed during the map stage
         * @param {string} mapContext.value - Value to be processed during the map stage
         * @since 2015.2
         */
        const map = (mapContext) => {
            const res = JSON.parse(mapContext.value);
            log.debug('searchResult', res);

            try {
                // var doc = '<record><internalid>' +
                //     res.find(oI => oI['label'] === 'Internal ID').value[0].value +
                //     '</internalid><trandate>' +
                //     res.find(oI => oI['label'] === 'Date').value +
                //     '</trandate></record>';
                
                // Regex per trovare i caratteri non validi nei nomi dei tag XML: FONDAMENTALE PER OTTENERE UN XML VALIDO
                const invalidCharsRegex = /[^a-zA-Z0-9:_-]/g;
                var doc = '';
                var ids = '';
                //var doc = '<' + tagRadiceLinee + '>';
                for (var i = 0; i < res.length; i++) {
                    //log.debug('res', res[i]);
                   //var impOrdinato = res.find(oI => oI['label'] === 'pIva').value;
                    
                    //log.debug('res.value', res[i].value);
                    //log.debug('res.value[0]', res[i].value[0]);
                    if(res[i].label === 'Internal ID'){
                        log.debug('id value', res[i].value[0].value);
                       ids += res[i].value[0].value;
                    }else{
                        let elem = '<' + res[i].label.replaceAll(invalidCharsRegex, '') + '>' +
                            (typeof(res[i].value) == 'object' ? checkListFields(res[i]) : (res[i].value != '' ? escapeXml(res[i].value) : "")) +
                            '</' + res[i].label.replaceAll(invalidCharsRegex, '') + '>'
                        doc += elem;
                        //log.debug('elem', elem);
                    }
                }
                //doc += '</' + tagRadiceLinee + '>';
                log.debug('doc', doc);
                mapContext.write({
                    key: 0,
                    value: {doc: doc.replaceAll('"',''), 
                            id: ids}
                });
            } catch (e) {
                log.error('Error creating XML element', e);
                mapContext.write({
                    key: 1,
                    value: e
                });
            }
        };

        /**
         * Defines the function that is executed when the reduce entry point is triggered. This entry point is triggered
         * automatically when the associated map stage is complete. This function is applied to each group in the provided context.
         * @param {Object} reduceContext - Data collection containing the groups to process in the reduce stage. This parameter is
         *     provided automatically based on the results of the map stage.
         * @param {Iterator} reduceContext.errors - Serialized errors that were thrown during previous attempts to execute the
         *     reduce function on the current group
         * @param {number} reduceContext.executionNo - Number of times the reduce function has been executed on the current group
         * @param {boolean} reduceContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {string} reduceContext.key - Key to be processed during the reduce stage
         * @param {List<String>} reduceContext.values - All values associated with a unique key that was passed to the reduce stage
         *     for processing
         * @since 2015.2
         */

        const reduce = (reduceContext) => {
         try {
            const invalidCharsRegex = /[^a-zA-Z0-9:_-]/g;
             log.debug('reduceContext.keys:'+reduceContext.key+'<br>reduceContext.values', reduceContext.values);
            var ss_spese_TS_header;
            ss_spese_TS_header = runtime.getCurrentScript().getParameter({
                    name: 'custscript_ss_header_ts'
                });
            log.debug('Script parameter ss: ' + ss_spese_TS_header);
            const tagRadiceTestata = runtime.getCurrentScript().getParameter({ name: 'custscript_tag_radice_testata_file' });
            var res = SS_MODULE.ssResults(ss_spese_TS_header, []);
            log.debug('res header ', res[0]);
            var header = '';
            var header_rec = res[0];
            for (var i = 0; i < header_rec.length; i++) {
                log.debug('res', header_rec[i]);
                if(header_rec[i].label !== 'nomeFileAllegato' && 
                   header_rec[i].label !== 'pincodeInvianteCifrato' && 
                   header_rec[i].label !== 'documento' && 
                   header_rec[i].label !== 'cfProprietarioCifrato'
                ){
                header += '<' + header_rec[i].label.replaceAll(invalidCharsRegex, '') + '>' +
                            (typeof(header_rec[i].value) == 'object' ? checkListFields(header_rec[i]) : (header_rec[i].value != '' ? escapeXml(header_rec[i].value) : "")) +
                            '</' + header_rec[i].label.replaceAll(invalidCharsRegex, '') + '>'      
                }
            }
            
            header = '<precompilata xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:noNamespaceSchemaLocation="730_precompilata.xsd">'+'<' 
                      + tagRadiceTestata + '>'+header+'</' + tagRadiceTestata + '>';

             log.debug('header', header);
            const tagRadiceLinee = runtime.getCurrentScript().getParameter({ name: 'custscript_tag_radice_linee_file' });
            log.debug('Script parameter tagRadiceLinee: ' + tagRadiceLinee);
            const headerXml = runtime.getCurrentScript().getParameter({ name: 'custscriptcustscript_header_xml' });
            log.debug('Script parameter headerXml: ' + headerXml);
            const endXml = runtime.getCurrentScript().getParameter({ name: 'custscriptcustscript_end_xml' });
            log.debug('Script parameter endXml: ' + endXml);
            //const param_rt = runtime.getParameter({ name: 'custscript_record_type_ss_to_xml' });
            //log.debug('param_rt', param_rt);
            var ids = '';
            var xmlBody = '';
            for (var i = 0; i < 3; i++) { //  reduceContext.values.length; i++) {    
                //var values = reduceContext.values.map(JSON.parse);
                var value = reduceContext.values[i];
                log.debug('value', value);
                xmlBody += ((value.replaceAll('"','').split(':')[1]).split(',')[0]);
                ids += value.split(':')[2].replaceAll('"','').replaceAll('}','')+';';
            }

                log.debug('ids', ids);
                //var xmlBody = reduceContext.values.doc.join('');
                //var ids = reduceContext.values.id.join(';');
                var xmlDocStr  = header+'<' + tagRadiceLinee + '>'+xmlBody+'</' + tagRadiceLinee + '>'+'</precompilata>';
                log.debug('xmlBody', xmlBody);
                // var xmlDocStr = '<?xml version="1.0" encoding="UTF-8"?><' + param_rt + '>' + xmlBody + '</' + param_rt + '>';
                //var xmlDocStr = headerXml + xmlBody + endXml;
                //log.debug('xmlDocStr', xmlDocStr);
             /* 
                var xmlDocument = xml.Parser.fromString({
                text: xmlBody
                });
*/
            //log.debug('xmlDocument', xmlDocument);
            // Create a file XML and save it in a specific folder of file cabinet
            var folderId = 1693; //findFolder('XML', 'Attachments to Send/Spese Sanitarie');
            var fileObj = file.create({
                name: Date.now() + '_xmlData.xml',
                fileType: file.Type.XMLDOC,
                contents: xmlDocStr, //xmlDocument,
                folder: folderId //48004 // Folder ID
            });
             // create an archive as a temporary file object
            var archiver = compress.createArchiver();
            /*
            archiver.add({
                file: xmlDocument
            });
            */
           var fileName = Date.now() + '_xmlData.zip';
            archiver.add({
                file: fileObj
            });
            var zipFile = archiver.archive({
                name: fileName
            });

            // save the archive to file cabinet
            zipFile.folder = folderId; //48004;
            zipFile.save();
            
            var folderIdIds = 1694; //findFolder('IDS', 'Attachments to Send/Spese Sanitarie');
            var fileObjIds = file.create({
                name: Date.now() + '_ids.txt',
                fileType: file.Type.PLAINTEXT,
                contents: ids,
                folder: folderIdIds //48004 // Folder ID
            });
            var fileIdIds = fileObjIds.save();
            log.debug('File ID', fileIdIds);
            var testataXml = '';
            var testata = res[0];
            for (var i = 0; i < testata.length; i++) {
                if(
                   header_rec[i].label !== 'documento' &&
                   header_rec[i].label !== 'cfProprietarioCifrato'
                ){
                    if(
                     header_rec[i].label === 'codiceRegione'
                    ){
                      testataXml += '<datiProprietario>';
                    }
                    if(
                     header_rec[i].label === 'nomeFileAllegato'
                    ){
                      testataXml += '<' + testata[i].label.replaceAll(invalidCharsRegex, '') + '>' +
                                fileName +
                                '</' + testata[i].label.replaceAll(invalidCharsRegex, '') + '>';
                    }else{

                       testataXml += '<' + testata[i].label.replaceAll(invalidCharsRegex, '') + '>' +
                                (typeof(testata[i].value) == 'object' ? checkListFields(testata[i]) : (testata[i].value != '' ? escapeXml(testata[i].value) : "")) +
                                '</' + testata[i].label.replaceAll(invalidCharsRegex, '') + '>'      
                    }
                }
            }
            testataXml +='</datiProprietario>';
            finalXmlString = headerXml +testataXml+'<documento>'+zipFile.getContents()+'</documento>'+ endXml;
            log.debug('Final file', finalXmlString);

            const sendXmlToThirdParty = async () => {
                try {
                    var headers = {
                            'Content-Type': 'text/xml; charset=utf-8', //'multipart/related',
                            'Accept-Encoding': 'gzip,deflate',
                            'SOAPAction': 'urn:inviaFileMtom',
                            'Authorization': 'Basic QVNDN1k3MlM6U2FsdmUxMjM='
                            };

                    const response = await https.request({
                        method: https.Method.POST,
                        url: 'https://test.m3gproxy.com/InvioTelematicoSS730pMtomWeb/InvioTelematicoSS730pMtomPort',
                        //url: 'https://invioSS730pTest.sanita.finanze.it/InvioTelematicoSS730pMtomWeb/InvioTelematicoSS730pMtomPort',
                        body: finalXmlString,
                        headers: headers
                    });

                    log.audit('HTTP POST Response', response.body);
                    return response;
                } catch (e) {
                    log.error('HTTP POST Failed', e);
                }
            };

            var responseWS = sendXmlToThirdParty();
            /*
            const massUpdateScriptId = 'customscript_ub_mu_update_esito_invio';
            var muTask = task.create({
                taskType: task.TaskType.MAP_REDUCE,
                scriptId: massUpdateScriptId,
                deploymentId: 'customdeploy_ub_mu_update_esito_invio',
            });

            log.debug('muTask', muTask);

            muTask.params = { custscript_xxns_response: responseWS,
                              custscript_file_ids: fileIdIds
            };
            log.debug('muTask.params', muTask.params);

            // Submit the map/reduce task
            try {
                var muTaskId = muTask.submit();
                log.debug({
                    title: 'muTaskId: ',
                    details: muTaskId,
                });
            } catch (error) {
                log.error({
                    title: 'muTaskId: ',
                    details: error,
                });
            }

               */
          } catch (e) {
                log.error('Errore reduce:', e)
          }
        };

        /**
         * Defines the function that is executed when the summarize entry point is triggered. This entry point is triggered
         * automatically when the associated reduce stage is complete. This function is applied to the entire result set.
         * @param {Object} summaryContext - Statistics about the execution of a map/reduce script
         * @param {number} summaryContext.concurrency - Maximum concurrency number when executing parallel tasks for the map/reduce
         *     script
         * @param {Date} summaryContext.dateCreated - The date and time when the map/reduce script began running
         * @param {boolean} summaryContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {Iterator} summaryContext.output - Serialized keys and values that were saved as output during the reduce stage
         * @param {number} summaryContext.seconds - Total seconds elapsed when running the map/reduce script
         * @param {number} summaryContext.usage - Total number of governance usage units consumed when running the map/reduce
         *     script
         * @param {number} summaryContext.yields - Total number of yields when running the map/reduce script
         * @param {Object} summaryContext.inputSummary - Statistics about the input stage
         * @param {Object} summaryContext.mapSummary - Statistics about the map stage
         * @param {Object} summaryContext.reduceSummary - Statistics about the reduce stage
         *     for processing 
        * @since 2015.2
         */
        const summarize = (summaryContext) => {
            log.debug('summarize ', summaryContext.output);
            
          
            // Code Example 1
            //Add additional code
            //...
      

            //Add additional code

            //SOURCE: https://system.netsuite.com/app/help/helpcenter.nl?fid=section_4344924195.htmlString(finalXmlString));
            /*

            */
            //chiamo mass update
        };

        return {
            getInputData,
            map,
            reduce,
            summarize
        };
    });
