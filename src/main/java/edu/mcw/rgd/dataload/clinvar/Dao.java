package edu.mcw.rgd.dataload.clinvar;

import edu.mcw.rgd.dao.impl.*;
import edu.mcw.rgd.dao.impl.variants.VariantDAO;
import edu.mcw.rgd.dao.spring.VariantQuery;
import edu.mcw.rgd.datamodel.*;
import edu.mcw.rgd.datamodel.ontology.Annotation;
import edu.mcw.rgd.datamodel.ontologyx.Term;
import edu.mcw.rgd.datamodel.ontologyx.TermSynonym;
import edu.mcw.rgd.datamodel.ontologyx.TermWithStats;
import edu.mcw.rgd.datamodel.variants.VariantMapData;
import edu.mcw.rgd.process.CounterPool;
import edu.mcw.rgd.process.Utils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.jdbc.object.BatchSqlUpdate;

import java.sql.Types;
import java.util.*;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author 2/11/14
 * @since 2:42 PM
 * wrapper to centralize all code accessing database
 */
public class Dao {

    public static final String ASSOC_TYPE = "variant_to_gene";

    Logger logStatus = LogManager.getLogger("loader");
    Logger logInsertedVariants = LogManager.getLogger("insertedVariants");
    Logger logUpdatedVariants = LogManager.getLogger("updatedVariants");
    Logger logGeneAssociations = LogManager.getLogger("geneAssociations");
    Logger logMapPos = LogManager.getLogger("mapPos");
    Logger logXdbIds = LogManager.getLogger("xdbIds");
    Logger logHgvsNames = LogManager.getLogger("hgvsNames");
    Logger logAliases = LogManager.getLogger("aliases");
    Logger logAnnotations = LogManager.getLogger("annotations");
    Logger logAnnotator = LogManager.getLogger("annotator");
    Logger logTraitNames = LogManager.getLogger("traitNameUpdates");
    Logger logSubmitters = LogManager.getLogger("submitterUpdates");
    Logger logNotes = LogManager.getLogger("notesUpdates");

    private AliasDAO aliasDAO = new AliasDAO();
    private AnnotationDAO annotationDAO = new AnnotationDAO();
    private AssociationDAO associationDAO = new AssociationDAO();
    private GeneDAO geneDAO = associationDAO.getGeneDAO();
    private GenomicElementDAO geDAO = new GenomicElementDAO();
    private MapDAO mapDAO = new MapDAO();
    private OntologyXDAO ontologyDAO = new OntologyXDAO();
    private RGDManagementDAO rgdIdDAO = new RGDManagementDAO();
    private VariantInfoDAO variantInfoDAO = new VariantInfoDAO();
    private XdbIdDAO xdbIdDAO = new XdbIdDAO();
    private VariantDAO vdao = new VariantDAO();
    private String deleteThresholdForStaleXdbIds;


    public String getConnectionInfo() {
        return geneDAO.getConnectionInfo();
    }

    /**
     * get variant object given its symbol and object type
     * @param symbol symbol of variant
     * @return VariantInfo object for variant matching the symbol or null
     * @throws Exception when unexpected error in spring framework occurs
     */
    public VariantInfo getVariantBySymbol(String symbol) throws Exception {

        List<VariantInfo> results = variantInfoDAO.getVariantsBySymbol(symbol);
        if( results.isEmpty() )
            return null;
        if( results.size()>1 ) {
            throw new Exception("Unexpected: multiple elements with OBJECT_KEY=7 and symbol="+symbol);
        }
        return results.get(0);
    }

    public VariantInfo getVariantByRCVandName(String name, String clinvarRCV, String symbol) throws Exception {

        // 1. lookup by ClinVar RCV accession (xdb_key=52) -- the most reliable match
        String sql = """
            SELECT v.*,ge.*,r.species_type_key,r.object_status,r.object_key
            FROM clinvar v,genomic_elements ge, rgd_ids r, rgd_acc_xdb x
            WHERE ge.rgd_id=r.rgd_id AND r.object_key=? AND v.rgd_id=ge.rgd_id
              AND x.rgd_id=v.rgd_id AND x.xdb_key=52 AND x.acc_id=?
            """;
        VariantQuery q1 = new VariantQuery(variantInfoDAO.getDataSource(), sql);
        List<VariantInfo> results = variantInfoDAO.execute(q1, new Object[]{7, clinvarRCV});
        if( results.size()==1 ) {
            return acceptOnlyHuman(results.get(0), "ClinVar RCV "+clinvarRCV);
        }

        // 2. lookup by symbol (CV<AlleleID>)
        sql = """
            SELECT v.*,ge.*,r.species_type_key,r.object_status,r.object_key
            FROM clinvar v,genomic_elements ge, rgd_ids r
            WHERE ge.symbol=? AND ge.rgd_id=r.rgd_id AND r.object_key=? AND v.rgd_id=ge.rgd_id
            """;
        VariantQuery q2 = new VariantQuery(variantInfoDAO.getDataSource(), sql);
        results = variantInfoDAO.execute(q2, new Object[]{symbol, 7});
        if( results.size()==1 ) {
            return acceptOnlyHuman(results.get(0), "symbol "+symbol);
        }
        if( results.size()>1 ) {
            LogManager.getLogger("dbg").warn("ambiguous symbol lookup: "+symbol+" matches "+results.size()+" rows; falling through");
        }

        // 3. legacy fallback: lookup by name. VCV uses generic names like "Single allele" for some
        //    records, which collide with thousands of existing rows -- treat as a non-match in that case
        sql = """
            SELECT v.*,ge.*,r.species_type_key,r.object_status,r.object_key
            FROM clinvar v,genomic_elements ge, rgd_ids r
            WHERE ge.name=? AND ge.rgd_id=r.rgd_id AND r.object_key=? AND v.rgd_id=ge.rgd_id
            """;
        VariantQuery q3 = new VariantQuery(variantInfoDAO.getDataSource(), sql);
        results = variantInfoDAO.execute(q3, new Object[]{name, 7});
        if( results.size()==1 ) {
            return acceptOnlyHuman(results.get(0), "name '"+name+"'");
        }
        if( results.size()>1 ) {
            LogManager.getLogger("dbg").warn("ambiguous name lookup: '"+name+"' matches "+results.size()+" rows; treating as new variant");
        }

        return null;
    }

    /**
     * Every ClinVar variant is human. The three lookups above are constrained to OBJECT_KEY 7 but
     * not to a species: they stay human-only because they all join through the CLINVAR table, which
     * has only ever held human rows. That is an assumption, not something the queries enforce, and
     * OBJECT_KEY 7 holds hundreds of millions of non-human variants -- so if the assumption is ever
     * broken, adopting one of those rows would be far worse than treating the variant as new.
     * <p>
     * The match is therefore rejected and reported rather than filtered out silently, which would
     * make such a variant quietly reappear as a new insert with no explanation.
     */
    VariantInfo acceptOnlyHuman(VariantInfo var, String matchedBy) {

        if( var==null || var.getSpeciesTypeKey()==SpeciesType.HUMAN ) {
            return var;
        }

        logStatus.error("SPECIES MISMATCH: RGD:"+var.getRgdId()+" matched by "+matchedBy
                +" is "+SpeciesType.getCommonName(var.getSpeciesTypeKey())
                +" (species_type_key="+var.getSpeciesTypeKey()+"), not human -- match rejected");
        GlobalCounters.getInstance().incrementCounter("VARIANTS_MATCH_REJECTED_NOT_HUMAN", 1);
        return null;
    }

    /**
     * insert variant into RGD database:
     * <ol>
     * <li>create a new RGD_ID (insert a new row into RGD_IDS)</li>
     * <li>insert variant with this new RGD_ID into GENOMIC_ELEMENTS</li>
     * <li>insert variant with this new RGD_ID into CLINVAR</li>
     * </ol>
     * Note: method must be synchronized to prevent issue with parallel calls to this method
     *       by multiple threads
     * @param var VariantInfo object
     * @return count of rows affected
     * @throws Exception when unexpected error in spring framework occurs
     */
    synchronized public int insertVariant(VariantInfo var) throws Exception{
        notesFixup(var);
        var.setRefNuc( truncateUpTo4000(var.getRefNuc()) );
        var.setVarNuc( truncateUpTo4000(var.getVarNuc()) );
        clinvarMergedFieldsFixup(var);

        RgdId rgdId = rgdIdDAO.createRgdId(RgdId.OBJECT_KEY_VARIANTS, "ACTIVE", Manager.SOURCE, SpeciesType.HUMAN);
        var.setRgdId(rgdId.getRgdId());
        var.setObjectKey(rgdId.getObjectKey());
        var.setSpeciesTypeKey(rgdId.getSpeciesTypeKey());
        int rowsAffected = 1 + variantInfoDAO.insertVariantInfo(var);
        logInsertedVariants.debug(var.dump("|"));
        return rowsAffected;
    }

    void notesFixup( VariantInfo info ) {
        String newNotes1 = info.getNotes();
        if( newNotes1 != null ) {
            if( newNotes1.length() > 3900 ) {
                String newNotes2 = newNotes1.substring(0, 3900)+" ...";
                logNotes.debug("### NOTES FIXUP  RGD:" + info.getRgdId());
                info.setNotes(newNotes2);
            }
        }
    }

    String truncateUpTo4000( String value ) {
        String newValue = value;
        if( value != null ) {
            if( value.length() > 3996 ) {
                newValue = value.substring(0, 3996)+" ...";
                LogManager.getLogger("dbg").warn("truncated to 4000: ["+value+"] ==> ["+newValue+"]");
            }
        }
        return newValue;
    }

    /** trim CLINVAR-table columns that are pipe-merged accumulators (one row carries one
     *  entry per ClinicalAssertion). VCV multiplied the per-submission count, so legacy-era
     *  4000-byte columns can overflow on highly-curated variants. column widths come from
     *  CLINVAR table schema; trimming is UTF-8-byte aware. */
    void clinvarMergedFieldsFixup(VariantInfo var) {
        var.setSubmitter(           trimToBytes(var.getSubmitter(),           4000));
        var.setClinicalSignificance(trimToBytes(var.getClinicalSignificance(),1000));
        var.setReviewStatus(        trimToBytes(var.getReviewStatus(),        1000));
        var.setMethodType(          trimToBytes(var.getMethodType(),           200));
        var.setMolecularConsequence(trimToBytes(var.getMolecularConsequence(), 200));
    }

    String trimToBytes(String value, int maxBytes) {
        if( value == null ) return null;
        try {
            byte[] bytes = value.getBytes("UTF-8");
            if( bytes.length <= maxBytes ) return value;
            int budget = maxBytes - 4; // reserve 4 bytes for " ..." suffix
            int len = Math.min(value.length(), maxBytes);
            String trimmed;
            do {
                trimmed = value.substring(0, len);
                len--;
            } while( trimmed.getBytes("UTF-8").length > budget && len > 0 );
            String result = trimmed + " ...";
            LogManager.getLogger("dbg").warn("trimmed to "+maxBytes+" bytes: ["+value+"] ==> ["+result+"]");
            return result;
        } catch( java.io.UnsupportedEncodingException e ) {
            return value; // UTF-8 is always available
        }
    }

    /**
     * Update variant in tables GENOMIC_ELEMENTS,CLINVAR given rgdID
     *
     * @return true if the variant has been updated;
     *   false otherwise (incoming variant is the same as variant in RGD)
     * @throws Exception when unexpected error in spring framework occurs
     */
    public boolean updateVariant(VariantInfo varNew, VariantInfo varOld) throws Exception{

        varNew.setRgdId(varOld.getRgdId());

        // trait names should stay unchanged: it will be updated by TraitNameCollection
        varNew.setTraitName(varOld.getTraitName());

        notesFixup(varNew);
        varNew.setRefNuc( truncateUpTo4000(varNew.getRefNuc()) );
        varNew.setVarNuc( truncateUpTo4000(varNew.getVarNuc()) );
        clinvarMergedFieldsFixup(varNew);

        String varOldDump = varOld.dump("|");
        String varNewDump = varNew.dump("|");
        if( varOldDump.equals(varNewDump) ) {
            return false;
        }
        logUpdatedVariants.debug("\nOLD: "+varOldDump+"\nNEW: "+varNewDump);
        try {
            variantInfoDAO.updateVariant(varNew);
        } catch(Exception e) {
            Logger l = LogManager.getLogger("dbg");
            l.warn("EXCEPTION\n"+
                    "OLD: "+varOldDump+"\n"+
                    "NEW: "+varNewDump+"\n"+
                    e.toString()
            );
            throw new RuntimeException(e);
        }
        return true;
    }

    public void updateTraitName(int rgdId, String oldTraitName, String newTraitName) throws Exception{

        String sql = "UPDATE clinvar SET trait_name=? WHERE rgd_id=?";

        logTraitNames.debug(rgdId
                + "\n    OLD " + oldTraitName
                + "\n    NEW " + newTraitName);

        variantInfoDAO.update(sql, newTraitName, rgdId);

        updateVariantLastModifiedDate(rgdId);
    }

    public void updateSubmitter(int rgdId, String oldSubmitter, String newSubmitter) throws Exception{

        String sql = "UPDATE clinvar SET submitter=? WHERE rgd_id=?";

        logSubmitters.debug(rgdId
                + "\n    OLD " + oldSubmitter
                + "\n    NEW " + newSubmitter);

        variantInfoDAO.update(sql, newSubmitter, rgdId);

        updateVariantLastModifiedDate(rgdId);
    }

    public void updateNotes(int rgdId, String oldNotes, String newNotes) throws Exception{

        String sql = "UPDATE genomic_elements SET notes=? WHERE rgd_id=?";

        logNotes.debug(rgdId
                + "\n    OLD " + oldNotes
                + "\n    NEW " + newNotes);

        geDAO.update(sql, newNotes, rgdId);

        updateVariantLastModifiedDate(rgdId);
    }

    public int getTotalNotesLength() throws Exception {
        String sql = "SELECT SUM(LENGTH(notes)) FROM genomic_elements WHERE source='CLINVAR'";
        return geDAO.getCount(sql);
    }

    /**
     * update last modified date for specified rgd id
     * @param rgdId rgd id
     * @throws Exception when unexpected error in spring framework occurs
     */
    public void updateVariantLastModifiedDate(int rgdId) throws Exception {
        rgdIdDAO.updateLastModifiedDate(rgdId);
    }

    public List<VariantInfo> getActiveVariants() throws Exception {
        return variantInfoDAO.getVariantsBySource("CLINVAR");

        /*
        String sql = "SELECT v.*,ge.*,r.species_type_key,r.object_status,r.object_key FROM clinvar v,genomic_elements ge, rgd_ids r "+
                "WHERE ge.source=? AND ge.rgd_id=r.rgd_id AND r.object_key=? AND v.rgd_id=ge.rgd_id "+
                "and Trait_name like '%Myoclonic-atonic epilepsy%'";
        VariantQuery q = new VariantQuery(geneDAO.getDataSource(), sql);
        return geneDAO.execute(q, new Object[]{"CLINVAR", 7});
        */
    }

    // =========== ASSOCIATED GENES =================

    public Gene getGene(int rgdId) throws Exception {
        return geneDAO.getGene(rgdId);
    }

    public List<Gene> getHomologs(int geneRgdId) throws Exception {
        return geneDAO.getHomologs(geneRgdId);
    }

    synchronized public List<Gene> getHumanGenesByGeneId(String geneId) throws Exception {
        List<Gene> geneList = _cacheGeneLists.get(geneId);
        if( geneList==null ) {
            geneList = xdbIdDAO.getActiveGenesByXdbId(XdbId.XDB_KEY_NCBI_GENE, geneId);
            Iterator<Gene> it = geneList.iterator();
            while( it.hasNext() ) {
                Gene gene = it.next();
                if( gene.getSpeciesTypeKey()!=SpeciesType.HUMAN )
                    it.remove();
            }
            _cacheGeneLists.put(geneId, geneList);
        }
        return geneList;
    }
    private static Map<String,List<Gene>> _cacheGeneLists = new HashMap<>();

    synchronized public List<Integer> getGeneRgdIdsBySymbol(String geneSymbol) throws Exception {
        List<Integer> geneList = _cacheGeneRgdIdsBySymbolMap.get(geneSymbol);
        if( geneList==null ) {
            geneList = geneDAO.getAllGeneRgdIdsBySymbol(geneSymbol, SpeciesType.HUMAN);
            _cacheGeneRgdIdsBySymbolMap.put(geneSymbol, geneList);
        }
        return geneList;
    }
    private static Map<String, List<Integer>> _cacheGeneRgdIdsBySymbolMap = new HashMap<>();


    public List<Integer> getAssociatedGenes(int variantRgdId) throws Exception {
        List<Association> associations = associationDAO.getAssociationsForMasterRgdId(variantRgdId, ASSOC_TYPE);
        List<Integer> rgdIds = new ArrayList<>(associations.size());
        for( Association assoc: associations ) {
            rgdIds.add(assoc.getDetailRgdId());
        }
        return rgdIds;
    }

    public int createGeneAssociation(int variantRgdId, int geneRgdId) throws Exception {

        Association assoc = new Association();
        assoc.setAssocType(ASSOC_TYPE);
        assoc.setMasterRgdId(variantRgdId);
        assoc.setDetailRgdId(geneRgdId);
        assoc.setSrcPipeline(Manager.SOURCE);
        associationDAO.insertAssociation(assoc);
        logGeneAssociations.debug("INSERT "+assoc.dump("|"));
        return assoc.getAssocKey();
    }

    public int deleteGeneAssociation(int variantRgdId, int geneRgdId) throws Exception {

        Association assoc = new Association();
        assoc.setAssocType(ASSOC_TYPE);
        assoc.setMasterRgdId(variantRgdId);
        assoc.setDetailRgdId(geneRgdId);
        assoc.setSrcPipeline(Manager.SOURCE);
        logGeneAssociations.debug("DELETE "+assoc.dump("|"));

        return associationDAO.deleteAssociations(variantRgdId, geneRgdId, ASSOC_TYPE);
    }

    // =========== XDB IDS =================

    public List<XdbId> getXdbIds(int variantRgdId) throws Exception {

        XdbId filter = new XdbId();
        filter.setRgdId(variantRgdId);
        filter.setSrcPipeline(Manager.SOURCE);
        return xdbIdDAO.getXdbIds(filter);
    }

    public List<XdbId> getXdbIds(int variantRgdId, int xdbKey) throws Exception {
        return xdbIdDAO.getXdbIdsByRgdId(xdbKey, variantRgdId);
    }

    public List<XdbId> getXdbIds(int variantRgdId, List<Integer> xdbKeys) throws Exception {
        return xdbIdDAO.getXdbIdsByRgdId(xdbKeys, variantRgdId);
    }

    /// xdb-id count for ClinVar pipeline
    public int getXdbIdCount() throws Exception {
        String sql = "SELECT COUNT(*) FROM rgd_acc_xdb WHERE src_pipeline='CLINVAR'";
        return xdbIdDAO.getCount(sql);
    }

    public int deleteStaleXdbIds(int originalXdbIdCount, Date staleXdbIdsCutoffDate, Logger log) throws Exception {

        int staleXdbIdsDeleteThresholdPerc = Integer.parseInt(getDeleteThresholdForStaleXdbIds().substring(0, getDeleteThresholdForStaleXdbIds().length()-1));
        int staleAnnotDeleteThresholdCount = (staleXdbIdsDeleteThresholdPerc*originalXdbIdCount) / 100;

        List<XdbId> obsoleteXdbIds = xdbIdDAO.getXdbIdsModifiedBefore(staleXdbIdsCutoffDate, "CLINVAR", 0);
        if( !obsoleteXdbIds.isEmpty() ) {
            GlobalCounters.getInstance().incrementCounter("XDB_IDS_OBSOLETE_COUNT", obsoleteXdbIds.size());
        }

        if( obsoleteXdbIds.size() > staleAnnotDeleteThresholdCount ) {

            log.warn("WARNING: OBSOLETE XDB IDS COUNT: "+obsoleteXdbIds.size());
            log.warn("WARNING: OBSOLETE XDB IDS DELETE THRESHOLD OF "+getDeleteThresholdForStaleXdbIds() + " IS: "+ staleAnnotDeleteThresholdCount);
            log.warn("WARNING: OBSOLETE XDB IDS NOT DELETED: "+getDeleteThresholdForStaleXdbIds()+" THRESHOLD VIOLATED!");
            return 0;
        }

        for( XdbId id: obsoleteXdbIds ) {
            logXdbIds.debug("DELETE "+id.dump("|"));
        }

        xdbIdDAO.deleteXdbIds(obsoleteXdbIds);
        if( !obsoleteXdbIds.isEmpty() ) {
            GlobalCounters.getInstance().incrementCounter("XDB_IDS_DELETED", obsoleteXdbIds.size());
        }
        return obsoleteXdbIds.size();
    }

    public int insertXdbIds(List<XdbId> xdbIds) throws Exception {
        int rowsAffected = xdbIdDAO.insertXdbs(xdbIds);
        for( XdbId id: xdbIds ) {
            logXdbIds.debug("INSERT "+id.dump("|"));
        }
        return rowsAffected;
    }

    // acc_xdb_keys whose modification date has to be refreshed, so that deleteStaleXdbIds() does not
    // mistake a row seen during this run for an obsolete one
    private final List<Integer> xdbIdKeysToRefresh = new ArrayList<>();
    private static final int XDB_ID_REFRESH_BATCH_SIZE = 50000;

    /**
     * Queues the given xdb ids for a modification-date refresh, issuing the update only once a
     * batch has built up.
     * <p>
     * This used to update immediately. Since it is called once per variant, and a variant carries
     * about ten xdb ids, that turned ~47 million row updates into ~4.5 million round trips --
     * rgdcore chunks an update at 1000 keys, so those statements were running at 1% of capacity.
     * Buffering leaves the set of updated rows identical while cutting the statement count by
     * roughly two orders of magnitude.
     */
    public int updateXdbIds(List<XdbId> xdbIds) throws Exception {

        List<Integer> batch = null;
        synchronized( xdbIdKeysToRefresh ) {
            for( XdbId id: xdbIds ) {
                xdbIdKeysToRefresh.add(id.getKey());
            }
            if( xdbIdKeysToRefresh.size() >= XDB_ID_REFRESH_BATCH_SIZE ) {
                batch = new ArrayList<>(xdbIdKeysToRefresh);
                xdbIdKeysToRefresh.clear();
            }
        }
        // the update runs outside the lock, so the parallel parsers are not held up by it
        return batch==null ? 0 : xdbIdDAO.updateModificationDate(batch);
    }

    /**
     * Writes out whatever updateXdbIds() has buffered.
     * <p>
     * MUST be called after parsing and before deleteStaleXdbIds(), otherwise xdb ids matched late
     * in the run would still carry an old modification date and be deleted as stale.
     */
    public int flushXdbIdUpdates() throws Exception {

        List<Integer> batch;
        synchronized( xdbIdKeysToRefresh ) {
            if( xdbIdKeysToRefresh.isEmpty() ) {
                return 0;
            }
            batch = new ArrayList<>(xdbIdKeysToRefresh);
            xdbIdKeysToRefresh.clear();
        }
        return xdbIdDAO.updateModificationDate(batch);
    }

    // =========== MAP DATA ===================

    public List<MapData> getMapData(int varRgdId) throws Exception {
        List<MapData> mds = mapDAO.getMapData(varRgdId);

        // filter out data with not-conforming source
        Iterator<MapData> it = mds.iterator();
        while( it.hasNext() ) {
            MapData md = it.next();
            if( !Utils.stringsAreEqualIgnoreCase(md.getSrcPipeline(), Manager.SOURCE) )
                it.remove();
        }
        return mds;
    }

    public void updateMapData(List<MapData> mds) throws Exception {

        mapDAO.updateMapData(mds);

        for( MapData md: mds ) {
            logMapPos.debug("UPDATE "+md.dump("|"));
        }
    }

    public void insertMapData(List<MapData> mds) throws Exception {

        mapDAO.insertMapData(mds);

        for( MapData md: mds ) {
            logMapPos.debug("INSERT "+md.dump("|"));
        }
    }

    public void deleteMapData(List<MapData> mds) throws Exception {

        mapDAO.deleteMapData(mds);

        for( MapData md: mds ) {
            logMapPos.debug("DELETE "+md.dump("|"));
        }
    }

    // =========== HGVS NAMES =================

    public List<HgvsName> getHgvsNames(int rgdId) throws Exception {
        return variantInfoDAO.getHgvsNames(rgdId);
    }

    public int insertHgvsNames(List<HgvsName> hgvsNames) throws Exception {
        int rowCount = variantInfoDAO.insertHgvsNames(hgvsNames);
        for( HgvsName hgvsName: hgvsNames ) {
            logHgvsNames.debug("INSERT "+hgvsName.dump("|"));
        }
        return rowCount;
    }

    public int deleteHgvsNames(List<HgvsName> hgvsNames) throws Exception {
        for( HgvsName hgvsName: hgvsNames ) {
            logHgvsNames.debug("DELETE "+hgvsName.dump("|"));
        }
        return variantInfoDAO.deleteHgvsNames(hgvsNames);
    }

    // =========== ALIASES =================

    public List<Alias> getAliases(int rgdId) throws Exception {
        return aliasDAO.getAliases(rgdId);
    }

    // must be synchronized as long as we won't use Oracle sequence to insert new alias
    synchronized public int insertAliases(List<Alias> aliases) throws Exception {
        int rowCount = aliasDAO.insertAliases(aliases);
        for( Alias alias: aliases ) {
            logAliases.debug("INSERT "+alias.dump("|"));
        }
        return rowCount;
    }

    synchronized public int deleteAliases(List<Alias> aliases) throws Exception {
        for( Alias alias: aliases ) {
            logAliases.debug("DELETE "+alias.dump("|"));
        }
        return aliasDAO.deleteAliases(aliases);
    }

    // =========== SO ACC ID =================

    public String validateSoAccId(String soAccId) throws Exception {

        Term term = ontologyDAO.getTermByAccId(soAccId);
        if( term!=null && term.isObsolete() ) {
            // the matching term is obsolete: try to find substitute term
            //
            // 1. see if the current term has a 'replaced_by' synonym
            for( TermSynonym tsyn: ontologyDAO.getTermSynonyms(soAccId) ) {
                if( Utils.stringsAreEqual(tsyn.getType(), "replaced_by") ) {
                    GlobalCounters.getInstance().incrementCounter("VARIANTS_WITH_SUBSTITUTE_SO_ACC_ID", 1);
                    return validateSoAccId(tsyn.getName());
                }
            }

            // 2. see if there is another term having our SO acc id as alt_id
            for( Term term2: ontologyDAO.getTermsBySynonym("SO", soAccId, "exact") ) {
                GlobalCounters.getInstance().incrementCounter("VARIANTS_WITH_SUBSTITUTE_SO_ACC_ID", 1);
                term = term2;
                break;
            }

            // 3. hard-coded substitutions
            if( soAccId.equals("SO:1000184") ) {
                soAccId = "SO:0001572"; // replace 'sequence_variant_causes_exon_loss' with 'exon_loss_variant'
                GlobalCounters.getInstance().incrementCounter("VARIANTS_WITH_SUBSTITUTE_SO_ACC_ID", 1);
                return validateSoAccId(soAccId);
            }
        }

        if( term==null || term.isObsolete() )
            throw new Exception("problematic so acc id: "+soAccId);
        return soAccId;
    }

    synchronized public List<Term> getRdoTermsBySynonym(String accId) throws Exception {
        // try the cache first
        List<Term> rdoTerms = _rdoTermsCache.get(accId);
        if( rdoTerms==null ) {
            // not in cache - query db
            rdoTerms = ontologyDAO.getTermsBySynonym("RDO", accId, "exact");
            Iterator<Term> it = rdoTerms.iterator();
            while( it.hasNext() ) {
                // skip obsolete terms
                Term term = it.next();
                if( term.isObsolete() )
                    it.remove();
                else
                    term.setComment(accId);
            }
            _rdoTermsCache.put(accId, rdoTerms);
        }
        return rdoTerms;
    }

    static HashMap<String, List<Term>> _rdoTermsCache = new HashMap<>();

    /**
     * get all active terms in given ontology
     * @param ontologyId ontology id
     * @return List of Term objects
     * @throws Exception if something wrong happens in spring framework
     */
    public List<Term> getActiveTerms(String ontologyId) throws Exception {
        return ontologyDAO.getActiveTerms(ontologyId);
    }

    /**
     * get synonyms for all active terms in given ontology
     * @param ontologyId ontology id
     * @return List of TermSynonym objects
     * @throws Exception if something wrong happens in spring framework
     */
    public List<TermSynonym> getActiveSynonyms(String ontologyId) throws Exception {
        return ontologyDAO.getActiveSynonyms(ontologyId);
    }

    /**
     * get an ontology term given term accession id;
     * return null if accession id is invalid
     * @param termAcc term accession id
     * @return Term object if given term found in database or null otherwise
     * @throws Exception if something wrong happens in spring framework
     */
    public TermWithStats getTermByAccId(String termAcc) throws Exception {
        return ontologyDAO.getTermWithStatsCached(termAcc, null);
    }

    public boolean isDescendantOf(String termAcc, String ancestorTermAcc) throws Exception {
        return ontologyDAO.isDescendantOf(termAcc, ancestorTermAcc);
    }

    // =========== ANNOTATIONS =================

    public int getAnnotationKey(Annotation annot) throws Exception {
        return annotationDAO.getAnnotationKey(annot);
    }

    public Annotation getAnnotation(int annotKey) throws Exception {
        return annotationDAO.getAnnotation(annotKey);
    }

    public void updateLastModifiedDateForAnnotation(int fullAnnotKey, int lastModifiedBy) throws Exception {
        annotationDAO.updateLastModified(fullAnnotKey, lastModifiedBy);
    }

    public int updateLastModified(List<Integer> fullAnnotKeys) throws Exception{
        return annotationDAO.updateLastModified(fullAnnotKeys);
    }

    public void updateAnnotation(Annotation annot) throws Exception {
        annotationDAO.updateAnnotation(annot);
    }

    public void insertAnnotation(Annotation annot) throws Exception {
        annotationDAO.insertAnnotation(annot);

        logAnnotations.debug("INSERT "+annot.dump("|"));
    }

    public int getCountOfAnnotationsByReference(int refRgdId, String dataSource, String aspect) throws Exception {
        return annotationDAO.getCountOfAnnotationsByReference(refRgdId, dataSource, aspect);
    }

    public int getAnnotationCount(int rgdId, String termAcc, String qualifier, int refRgdId) throws Exception {

        String key = rgdId+"|"+termAcc+"|"+qualifier;
        Integer cnt = _annotCache2.get(key);
        if( cnt!=null ) {
            return cnt;
        }

        List<Annotation> annots = annotationDAO.getAnnotations(rgdId, termAcc);
        Iterator<Annotation> it = annots.iterator();
        while( it.hasNext() ) {
            Annotation a = it.next();
            if( refRgdId==a.getRefRgdId() ) {
                it.remove();
                continue;
            }
            if( !Utils.stringsAreEqual(qualifier, a.getQualifier()) ) {
                it.remove();
            }
        }
        _annotCache2.put(key, annots.size());
        return annots.size();
    }
    static ConcurrentHashMap<String, Integer> _annotCache2 = new ConcurrentHashMap<>();

    /**
     * stale annotations: created by the pipeline, for given aspect, not refreshed in the current run;
     * that is LAST_MODIFIED_DATE older than the pipeline start, or NULL (older code versions wrote NULL
     * on annotation update, and such rows were never selected for deletion by 'LAST_MODIFIED_DATE < ?');
     * every annotation produced in the current run has LAST_MODIFIED_DATE set to the current time
     */
    List<Annotation> getStaleAnnotations(int createdBy, Date dt, String aspect) throws Exception {
        String sql = """
            SELECT * FROM full_annot
            WHERE created_by=? AND aspect=?
              AND (last_modified_date<? OR last_modified_date IS NULL)
            """;
        return annotationDAO.executeAnnotationQuery(sql, createdBy, aspect, dt);
    }

    public int deleteObsoleteAnnotations(int createdBy, Date dt, String staleAnnotDeleteThresholdStr, int refRgdId, String dataSource, int origAnnotCount, CounterPool counters, String aspect) throws Exception{

        // convert delete-threshold string to number; i.e. '5%' --> '5'
        int staleAnnotDeleteThresholdPerc = Integer.parseInt(staleAnnotDeleteThresholdStr.substring(0, staleAnnotDeleteThresholdStr.length()-1));
        // compute maximum allowed number of stale annots to be deleted
        int annotCount = getCountOfAnnotationsByReference(refRgdId, dataSource, aspect);
        int staleAnnotDeleteLimit = (staleAnnotDeleteThresholdPerc * origAnnotCount) / 100;

        List<Annotation> staleAnnots = getStaleAnnotations(createdBy, dt, aspect);
        int staleAnnotsWithNoDate = 0;
        for( Annotation ann: staleAnnots ) {
            if( ann.getLastModifiedDate()==null ) {
                staleAnnotsWithNoDate++;
            }
        }

        String ont = aspect.equals("D") ? "RDO" : aspect.equals("H") ? "HPO" : aspect;

        logAnnotator.info(ont+" total annotation count: "+Utils.formatThousands(annotCount));
        logAnnotator.info(ont+" stale annotation delete limit ("+staleAnnotDeleteThresholdStr+"): "+Utils.formatThousands(staleAnnotDeleteLimit));
        logAnnotator.info(ont+" stale annotations to be deleted: "+Utils.formatThousands(staleAnnots.size()));
        logAnnotator.info(ont+"   of which with no LAST_MODIFIED_DATE: "+Utils.formatThousands(staleAnnotsWithNoDate));

        int newAnnotCount = annotCount - staleAnnots.size();
        int annotDiffCount = newAnnotCount - origAnnotCount;
        if( annotDiffCount<0 && annotDiffCount+staleAnnotDeleteLimit<0 ) {
            logAnnotator.info("*** DELETE of stale annots aborted! *** "+staleAnnotDeleteThresholdStr+" delete threshold exceeded!");
            return 0;
        }

        List<Integer> staleAnnotKeys = new ArrayList<>();
        for( Annotation ann: staleAnnots ) {
            logAnnotations.debug("DELETE "+ann.dump("|"));
            staleAnnotKeys.add(ann.getKey());

            if( ann.getRgdObjectKey()==1 ) {
                // ISO evidence marks ortholog gene annotations; everything else is a human gene annotation
                if( Utils.stringsAreEqual(ann.getEvidence(), "ISO") ) {
                    counters.increment(ont+" gene ortholog deleted");
                } else {
                    counters.increment(ont+" gene human deleted");
                }
            } else {
                counters.increment(ont+" variant deleted");
            }
        }
        return annotationDAO.deleteAnnotations(staleAnnotKeys);
    }

    public List<VariantMapData> getVariantByRgdId(int rgdId) throws Exception{
        return vdao.getVariantsByRgdId(rgdId);
    }

    public void updateVariantRsID(List<VariantMapData> mapsData) throws Exception {
        BatchSqlUpdate sql2 = new BatchSqlUpdate(this.vdao.getDataSource(),
                "update variant set RS_ID=? where RGD_ID=?",
                new int[]{Types.VARCHAR,Types.INTEGER});
        sql2.compile();
        for( VariantMapData v: mapsData) {
            long id = v.getId();
            sql2.update(v.getRsId(),id);
        }
        sql2.flush();
    }

    public void setDeleteThresholdForStaleXdbIds(String deleteThresholdForStaleXdbIds) {
        this.deleteThresholdForStaleXdbIds = deleteThresholdForStaleXdbIds;
    }

    public String getDeleteThresholdForStaleXdbIds() {
        return deleteThresholdForStaleXdbIds;
    }
}
