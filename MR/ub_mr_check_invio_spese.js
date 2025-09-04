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

            log.debug('searchResult', res);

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
        
            var finalXmlString = '<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" xmlns:ric="http://ricevutapdf.p730.sanita.sogei.it/">
   '<soapenv:Header/>'+
   '<soapenv:Body>'+
    '  <ric:RicevutaPdf>'+
        ' <DatiInputRichiesta>'+
          '  <pinCode>pqv9E6ltANb8N1YfBulvGeDr99xQjnz0x5n3ofZ9nAhaMtOogGrKIatgi7gnWU3NnF/BWp0q/XPz+DmVpNwBMtyoUDL7Z6Qkn4pDdHZetQT0BVGMd7r/BEp4Plxxezdj2KKiWBo8l86GfKL3TcATJrRF6NLV3khrqGcyuhliekc=</pinCode>'+
           ' <protocollo>99161013000730307</protocollo>'+
           ' <opzionale1></opzionale1>'+
           ' <opzionale2></opzionale2>'+
           ' <opzionale3></opzionale3>'+
        ' </DatiInputRichiesta>'+
      '</ric:RicevutaPdf>'+
  ' </soapenv:Body>'+
'</soapenv:Envelope>';
            log.debug('Final file', finalXmlString);

            const sendXmlToThirdParty = async () => {
                try {
                    var headers = {
                            'Content-Type': 'multipart/related',
                            'Accept-Encoding': 'gzip,deflate',
                            'Authorization': 'IkFTQzdZNzJTOlNhbHZlMTIzIiANCg=='
                            };

                    const response = await https.request({
                        method: https.Method.POST,
                        url: 'https://invioss730p.sanita.finanze.it/Ricevute730ServiceWeb/ricevutePdf',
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
