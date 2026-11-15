package org.eclipse.kura.core.data.util;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.eclipse.kura.*;
import org.eclipse.kura.configuration.*;
import org.eclipse.kura.configuration.ConfigurationRevisionService.*;
import org.eclipse.kura.configuration.metatype.OCD;
import org.junit.jupiter.api.Test;

class ConditionalCloudStackTest {
    static final String ROOT="owned.cloud",DATA="owned.data",TRANSPORT="owned.transport",TOKEN="a".repeat(64);
    static final String RF="root.factory",DF="data.factory",TF="transport.factory";
    static ReadView view(String pid,String factory,Map<String,Object> values,String revision){
        var properties=new HashMap<>(values);properties.put("service.factoryPid",factory);
        ComponentConfiguration configuration=new ComponentConfiguration(){
            public String getPid(){return pid;}public OCD getDefinition(){return null;}
            public OCD getLocalizedDefinition(String locale){return null;}public Map<String,Object> getConfigurationProperties(){return properties;}
        };
        return new ReadView(){public ComponentConfiguration configuration(){return configuration;}public String revision(){return revision;}};
    }
    static class Fixture {
        final ConfigurationService cs=mock(ConfigurationService.class,withSettings().extraInterfaces(ConfigurationRevisionService.class));
        final ConfigurationRevisionService revisions=(ConfigurationRevisionService)cs;
        final ConditionalCloudStack stack;
        final Map<String,ReadView> views=new HashMap<>();
        Fixture()throws Exception{this(DATA,TRANSPORT);}
        Fixture(String data,String transport)throws Exception{
            stack=new ConditionalCloudStack(cs,RF,DF,TF);
            views.put(ROOT,view(ROOT,RF,Map.of("DataService.target",ConditionalCloudStack.pidFilter(data)),TOKEN));
            views.put(data,view(data,DF,Map.of("DataTransportService.target",ConditionalCloudStack.pidFilter(transport)),TOKEN));
            views.put(transport,view(transport,TF,Map.of(),TOKEN));
            when(revisions.readRevisionView(anyString())).thenAnswer(i->views.get(i.getArgument(0)));
            when(revisions.readRevisionViews(anySet())).thenAnswer(i->new HashMap<>(views));
        }
        Map<String,String> baseline(){var result=new HashMap<String,String>();views.forEach((pid,view)->result.put(pid,view.revision()));return result;}
        void noLegacy()throws Exception{verify(cs,never()).createFactoryConfiguration(anyString(),anyString(),anyMap(),anyBoolean());
            verify(cs,never()).deleteFactoryConfiguration(anyString(),anyBoolean());}
    }
    @Test void creationAdmitsAllThreeAbsentPidsWithNativeBindingsAndOneCorePlan()throws Exception{
        var f=new Fixture();var admitted=f.stack.create(ROOT,"name","description");assertEquals(3,admitted.size());assertTrue(admitted.contains(ROOT));
        verify(f.revisions,times(1)).applyConfigurationPlanIfUnchanged(eq(List.of()),argThat(creations->{
            if(creations.size()!=3)return false;var transport=creations.get(0);var data=creations.get(1);var root=creations.get(2);
            try{return TF.equals(transport.factoryPid())&&DF.equals(data.factoryPid())&&RF.equals(root.factoryPid())
                &&ConditionalCloudStack.pidFilter(transport.pid()).equals(data.properties().get("DataTransportService.target"))
                &&ConditionalCloudStack.pidFilter(data.pid()).equals(root.properties().get("DataService.target"))
                &&"name".equals(root.properties().get(ConfigurationService.KURA_CLOUD_FACTORY_NAME));}catch(Rejected e){return false;}
        }),eq(Set.of()),eq(Map.of()));f.noLegacy();
    }
    @Test void creationFailurePropagatesOnceWithoutLegacyCompensation()throws Exception{
        var f=new Fixture();var error=new KuraException(KuraErrorCode.CONFIGURATION_UPDATE,"private");
        doThrow(error).when(f.revisions).applyConfigurationPlanIfUnchanged(anyList(),anyList(),anySet(),anyMap());
        assertSame(error,assertThrows(KuraException.class,()->f.stack.create(ROOT,null,null)));
        verify(f.revisions,times(1)).applyConfigurationPlanIfUnchanged(anyList(),anyList(),anySet(),anyMap());f.noLegacy();
    }
    @Test void readUsesOneCompletePairedBatchAndPreservesOriginalTokens()throws Exception{
        var f=new Fixture();var view=f.stack.read(ROOT);assertEquals(Set.of(ROOT,DATA,TRANSPORT),view.keySet());assertEquals(TOKEN,view.get(ROOT).revision());
        verify(f.revisions,times(1)).readRevisionViews(Set.of(ROOT,DATA,TRANSPORT));assertThrows(UnsupportedOperationException.class,view::clear);f.noLegacy();
    }
    @Test void retargetedOrIncompleteBatchCannotProduceAnEditableStack()throws Exception{
        for(boolean missing:new boolean[]{false,true}){var f=new Fixture();var batch=new HashMap<>(f.views);
            if(missing)batch.remove(TRANSPORT);else batch.put(ROOT,view(ROOT,RF,Map.of("DataService.target","(kura.service.pid=changed)"),"b".repeat(64)));
            when(f.revisions.readRevisionViews(anySet())).thenReturn(batch);
            assertEquals(Reason.CONFLICT,assertThrows(Rejected.class,()->f.stack.read(ROOT)).getReason());f.noLegacy();}
    }
    @Test void wrongNativeFactoryIdentityFailsBeforeDeletion()throws Exception{
        for(String pid:List.of(ROOT,DATA,TRANSPORT)){var f=new Fixture();var old=f.views.get(pid);
            f.views.put(pid,view(pid,"unrelated.factory",old.configuration().getConfigurationProperties(),TOKEN));
            assertEquals(Reason.UNSUPPORTED,assertThrows(Rejected.class,()->f.stack.read(ROOT)).getReason());f.noLegacy();}
    }
    @Test void escapedLiteralPidsRoundTripWithoutWildcardResolution()throws Exception{
        String data="data*(x)\\tail",transport="transport*(y)\\tail";var f=new Fixture(data,transport);
        assertEquals(Set.of(ROOT,data,transport),f.stack.read(ROOT).keySet());
    }
    @Test void wildcardCompoundAndMalformedBindingsRejectWithoutGuessing()throws Exception{
        for(String expression:List.of("(kura.service.pid=owned.*)","(&(kura.service.pid=owned.data)(other=value))","broken","(kura.service.pid=)")){
            var f=new Fixture();f.views.put(ROOT,view(ROOT,RF,Map.of("DataService.target",expression),TOKEN));
            assertThrows(Rejected.class,()->f.stack.read(ROOT));verify(f.revisions,never()).readRevisionViews(anySet());f.noLegacy();}
    }
    @Test void cyclicStackMembershipIsRejected()throws Exception{
        var f=new Fixture();f.views.put(DATA,view(DATA,DF,Map.of("DataTransportService.target","(kura.service.pid="+ROOT+")"),TOKEN));
        assertEquals(Reason.UNSUPPORTED,assertThrows(Rejected.class,()->f.stack.read(ROOT)).getReason());f.noLegacy();
    }
    @Test void deletionUsesOnlyTheStrongerCorePlanAndDisplayedTokens()throws Exception{
        var f=new Fixture();var expected=f.baseline();f.stack.delete(ROOT,expected);
        verify(f.revisions,times(1)).applyConfigurationPlanIfUnchanged(eq(List.of()),eq(List.of()),eq(expected.keySet()),eq(expected),
                argThat(guard->guard.factoryPids().equals(Map.of(ROOT,RF,DATA,DF,TRANSPORT,TF))&&guard.pidReferenceProperties().contains("cloud.endpoint.service.pid")));
        verify(f.revisions,never()).applyConfigurationPlanIfUnchanged(anyList(),anyList(),anySet(),anyMap());f.noLegacy();
    }
    @Test void staleMissingExtraOrMalformedDisplayedTokensCannotAuthorizeDeletion()throws Exception{
        for(int variant=0;variant<4;variant++){var f=new Fixture();var expected=f.baseline();switch(variant){case 0:expected.put(DATA,"b".repeat(64));break;
            case 1:expected.remove(DATA);break;case 2:expected.put("extra",TOKEN);break;default:expected.put(DATA,"old");}
            assertEquals(Reason.CONFLICT,assertThrows(Rejected.class,()->f.stack.delete(ROOT,expected)).getReason());
            verify(f.revisions,never()).applyConfigurationPlanIfUnchanged(anyList(),anyList(),anySet(),anyMap(),any());f.noLegacy();}
    }
    @Test void unsupportedConfigurationProviderCannotFallBack()throws Exception{
        var cs=mock(ConfigurationService.class);assertEquals(Reason.UNSUPPORTED,assertThrows(Rejected.class,()->new ConditionalCloudStack(cs,RF,DF,TF)).getReason());verifyNoInteractions(cs);
    }
    @Test void emptyControlAndOversizePidsRejectBeforeAnyCoreSubmission()throws Exception{
        for(String pid:new String[]{null," ","bad\nvalue","a".repeat(513)}){var f=new Fixture();
            assertEquals(Reason.INVALID_ARGUMENT,assertThrows(Rejected.class,()->f.stack.create(pid,null,null)).getReason());
            verify(f.revisions,never()).applyConfigurationPlanIfUnchanged(anyList(),anyList(),anySet(),anyMap());f.noLegacy();}
    }
}
